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

import org.apache.doris.catalog.AggregateType;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.Index;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.MaterializedIndex.IndexExtState;
import org.apache.doris.catalog.MaterializedIndexMeta;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.catalog.Replica;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.catalog.Table;
import org.apache.doris.catalog.Tablet;
import org.apache.doris.catalog.info.ColumnPosition;
import org.apache.doris.catalog.info.IndexType;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.Pair;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.common.util.PropertyAnalyzer;
import org.apache.doris.indexpolicy.DropIndexPolicyLog;
import org.apache.doris.indexpolicy.IndexPolicy;
import org.apache.doris.indexpolicy.IndexPolicyMgr;
import org.apache.doris.indexpolicy.IndexPolicyTypeEnum;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.trees.plans.commands.AlterTableCommand;
import org.apache.doris.nereids.trees.plans.commands.Command;
import org.apache.doris.nereids.trees.plans.commands.ShowBuildIndexCommand;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.persist.TableAddOrDropInvertedIndicesInfo;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.task.UpdateTabletMetaInfoTask;
import org.apache.doris.transaction.TransactionState;
import org.apache.doris.utframe.TestWithFeService;

import com.google.common.base.Strings;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.lang.reflect.Method;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntSupplier;
import java.util.stream.Collectors;

public class SchemaChangeHandlerTest extends TestWithFeService {
    private static final Logger LOG = LogManager.getLogger(SchemaChangeHandlerTest.class);
    private static final String DROP_INDEX_COOLED_POLICY = "sc_drop_index_cooled_policy";
    private int jobSize = 0;

    @Override
    protected void runBeforeAll() throws Exception {
        FeConstants.default_scheduler_interval_millisecond = 10;
        // create database db1
        createDatabase("test");

        // create tables
        String createAggTblStmtStr = "CREATE TABLE IF NOT EXISTS test.sc_agg (\n" + "user_id LARGEINT NOT NULL,\n"
                + "date DATE NOT NULL,\n" + "city VARCHAR(20),\n" + "age SMALLINT,\n" + "sex TINYINT,\n"
                + "last_visit_date DATETIME REPLACE DEFAULT '1970-01-01 00:00:00',\n" + "cost BIGINT SUM DEFAULT '0',\n"
                + "max_dwell_time INT MAX DEFAULT '0',\n" + "min_dwell_time INT MIN DEFAULT '99999')\n"
                + "AGGREGATE KEY(user_id, date, city, age, sex)\n" + "DISTRIBUTED BY HASH(user_id) BUCKETS 1\n"
                + "PROPERTIES ('replication_num' = '1', 'light_schema_change' = 'true');";
        createTable(createAggTblStmtStr);

        String createUniqTblStmtStr = "CREATE TABLE IF NOT EXISTS test.sc_uniq (\n" + "user_id LARGEINT NOT NULL,\n"
                + "username VARCHAR(50) NOT NULL,\n" + "city VARCHAR(20),\n" + "age SMALLINT,\n" + "sex TINYINT,\n"
                + "phone LARGEINT,\n" + "address VARCHAR(500),\n" + "register_time DATETIME)\n"
                + "UNIQUE  KEY(user_id, username)\n" + "DISTRIBUTED BY HASH(user_id) BUCKETS 1\n"
                + "PROPERTIES ('replication_num' = '1', 'light_schema_change' = 'true',\n"
                + "'enable_unique_key_merge_on_write' = 'true');";
        createTable(createUniqTblStmtStr);

        String createDupTblStmtStr = "CREATE TABLE IF NOT EXISTS test.sc_dup (\n" + "timestamp DATETIME,\n"
                + "type INT,\n" + "error_code INT,\n" + "error_msg VARCHAR(1024),\n" + "op_id BIGINT,\n"
                + "op_time DATETIME)\n" + "DUPLICATE  KEY(timestamp, type)\n" + "DISTRIBUTED BY HASH(type) BUCKETS 1\n"
                + "PROPERTIES ('replication_num' = '1', 'light_schema_change' = 'true');";
        createTable(createDupTblStmtStr);

        String createAggTblStmtStrForStruct = "CREATE TABLE IF NOT EXISTS test.sc_agg_s (\n"
                + "user_id LARGEINT NOT NULL,\n"
                + "date DATE NOT NULL,\n" + "city VARCHAR(20),\n" + "age SMALLINT,\n" + "sex TINYINT,\n"
                + "last_visit_date DATETIME REPLACE DEFAULT '1970-01-01 00:00:00',\n" + "cost BIGINT SUM DEFAULT '0',\n"
                + "max_dwell_time INT MAX DEFAULT '0',\n" + "min_dwell_time INT MIN DEFAULT '99999')\n"
                + "AGGREGATE KEY(user_id, date, city, age, sex)\n" + "DISTRIBUTED BY HASH(user_id) BUCKETS 1\n"
                + "PROPERTIES ('replication_num' = '1', 'light_schema_change' = 'true');";
        createTable(createAggTblStmtStrForStruct);

        String createUniqTblStmtStrForStruct = "CREATE TABLE IF NOT EXISTS test.sc_uniq_s (\n"
                + "user_id LARGEINT NOT NULL,\n"
                + "username VARCHAR(50) NOT NULL,\n" + "city VARCHAR(20),\n" + "age SMALLINT,\n" + "sex TINYINT,\n"
                + "phone LARGEINT,\n" + "address VARCHAR(500),\n" + "register_time DATETIME)\n"
                + "UNIQUE  KEY(user_id, username)\n" + "DISTRIBUTED BY HASH(user_id) BUCKETS 1\n"
                + "PROPERTIES ('replication_num' = '1', 'light_schema_change' = 'true',\n"
                + "'enable_unique_key_merge_on_write' = 'true');";
        createTable(createUniqTblStmtStrForStruct);

        String createDupTblStmtStrForStruct = "CREATE TABLE IF NOT EXISTS test.sc_dup_s (\n" + "timestamp DATETIME,\n"
                + "type INT,\n" + "error_code INT,\n" + "error_msg VARCHAR(1024),\n" + "op_id BIGINT,\n"
                + "op_time DATETIME)\n" + "DUPLICATE  KEY(timestamp, type)\n" + "DISTRIBUTED BY HASH(type) BUCKETS 1\n"
                + "PROPERTIES ('replication_num' = '1', 'light_schema_change' = 'true');";
        createTable(createDupTblStmtStrForStruct);

        String createSeqMapTblStmt = "CREATE TABLE IF NOT EXISTS test.sc_seq_map "
                + "(k1 bigint, k2 date, c varchar(20), d varchar(20), s1 bigint)ENGINE = OLAP \n"
                + "UNIQUE KEY(k1, k2) DISTRIBUTED BY HASH(k1) BUCKETS 1 "
                + "PROPERTIES('replication_num' = '1', 'light_schema_change' = 'true', "
                + "'sequence_mapping.s1' = 'c,d', 'enable_unique_key_merge_on_write' = 'false')";
        createTable(createSeqMapTblStmt);
    }

    private void waitAlterJobDone(Map<Long, AlterJobV2> alterJobs) throws Exception {
        for (AlterJobV2 alterJobV2 : alterJobs.values()) {
            while (!alterJobV2.getJobState().isFinalState()) {
                LOG.info("alter job {} is running. state: {}", alterJobV2.getJobId(), alterJobV2.getJobState());
                Thread.sleep(1000);
            }
            LOG.info("alter job {} is done. state: {}", alterJobV2.getJobId(), alterJobV2.getJobState());
            Assertions.assertEquals(AlterJobV2.JobState.FINISHED, alterJobV2.getJobState());

            Database db = Env.getCurrentInternalCatalog().getDbOrMetaException(alterJobV2.getDbId());
            OlapTable tbl = (OlapTable) db.getTableOrMetaException(alterJobV2.getTableId(), Table.TableType.OLAP);
            while (tbl.getState() != OlapTable.OlapTableState.NORMAL) {
                Thread.sleep(1000);
            }
        }
    }

    private void executeAlterAndVerify(String alterStmt, OlapTable tbl, String expectedStruct, int expectSchemaVersion,
            String columnName) throws Exception {
        alterTable(alterStmt, connectContext);
        waitAlterJobDone(Env.getCurrentEnv().getSchemaChangeHandler().getAlterJobsV2());
        jobSize++;

        tbl.readLock();
        try {
            Column column = tbl.getColumn(columnName);
            Assertions.assertTrue(column.getType().toSql().toLowerCase().contains(expectedStruct.toLowerCase()),
                    "Actual struct: " + column.getType().toSql());
            // then check schema version increase
            MaterializedIndexMeta indexMeta = tbl.getIndexMetaByIndexId(tbl.getBaseIndexId());
            int schemaVersion = indexMeta.getSchemaVersion();
            LOG.info("schema version: {}", schemaVersion);
            Assertions.assertEquals(expectSchemaVersion, schemaVersion);
        } finally {
            tbl.readUnlock();
        }
    }

    private void expectException(String alterStmt, String expectedErrorMsg) {
        try {
            alterTable(alterStmt, connectContext);
            waitAlterJobDone(Env.getCurrentEnv().getSchemaChangeHandler().getAlterJobsV2());
            Assertions.fail("Expected exception: " + expectedErrorMsg);
        } catch (Exception e) {
            System.out.println(e.getMessage());
            Assertions.assertTrue(e.getMessage().contains(expectedErrorMsg),
                    "Actual error: " + e.getMessage() + "\nExpected: " + expectedErrorMsg);
        }
    }

    @Test
    public void testAddPathIndexBesideValuesIndex() throws Exception {
        createTable("CREATE TABLE test.values_add_path (id INT, v VARIANT, "
                + "INDEX root_idx(v) USING INVERTED PROPERTIES("
                + "'variant_index_scope'='values','parser'='english')) "
                + "DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 "
                + "PROPERTIES('replication_num'='1','inverted_index_storage_format'='SNII')");
        alterTable("ALTER TABLE test.values_add_path ADD INDEX path_idx(v) USING INVERTED "
                + "PROPERTIES('parser'='english')", connectContext);
        waitAlterJobDone(Env.getCurrentEnv().getSchemaChangeHandler().getAlterJobsV2());
        jobSize++;
        expectException("ALTER TABLE test.values_add_path ADD INDEX duplicate_path(v) USING INVERTED "
                + "PROPERTIES('parser'='english')", "same analyzer selector");
    }

    @Test
    public void testValuesIndexDdlRestrictions() throws Exception {
        boolean enableAddIndexForNewData = connectContext.getSessionVariable().isEnableAddIndexForNewData();
        connectContext.getSessionVariable().setEnableAddIndexForNewData(true);
        try {
            String ddl = "CREATE TABLE test.values_ddl (id INT, v VARIANT, "
                    + "INDEX values_idx(v) USING INVERTED PROPERTIES "
                    + "('variant_index_scope'='values','parser'='unicode')%s) "
                    + "DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 "
                    + "PROPERTIES('replication_num'='1','inverted_index_storage_format'='SNII')";
            createTable(String.format(ddl, ""));
            for (Map.Entry<String, String> rejected : Map.of(
                    "ALTER TABLE test.values_ddl ADD INDEX another_values(v) USING INVERTED "
                            + "PROPERTIES('variant_index_scope'='values','parser'='english')", "only one values index",
                    "CREATE INDEX added_values ON test.values_ddl(v) USING INVERTED "
                            + "PROPERTIES('variant_index_scope'='values','parser'='english')", "only one values index",
                    "BUILD INDEX values_idx ON test.values_ddl", "BUILD INDEX is not supported on a table with"
                            + " a VARIANT values index").entrySet()) {
                Exception error = Assertions.assertThrows(Exception.class, () -> executeNereidsSql(rejected.getKey()));
                Assertions.assertTrue(error.getMessage().contains(rejected.getValue()), error.getMessage());
            }
            try (MockedStatic<Config> config = Mockito.mockStatic(Config.class, Mockito.CALLS_REAL_METHODS)) {
                config.when(Config::isCloudMode).thenReturn(true);
                Exception error = Assertions.assertThrows(Exception.class,
                        () -> executeNereidsSql("BUILD INDEX ON test.values_ddl"));
                Assertions.assertTrue(error.getMessage().contains("BUILD INDEX is not supported on a table with"
                                + " a VARIANT values index"),
                        error.getMessage());
            }
            Exception duplicate = Assertions.assertThrows(Exception.class,
                    () -> createTable(String.format(ddl.replace("values_ddl", "duplicate_values_ddl"),
                            ", INDEX duplicate_idx(v) USING INVERTED PROPERTIES "
                                    + "('variant_index_scope'='values','parser'='english')")));
            Assertions.assertTrue(duplicate.getMessage().contains("VARIANT column supports only one values index"),
                    duplicate.getMessage());
        } finally {
            connectContext.getSessionVariable().setEnableAddIndexForNewData(enableAddIndexForNewData);
        }
    }

    @Test
    public void testValuesIndexRejectsBuildOfAnotherIndex() throws Exception {
        createTable("CREATE TABLE test.values_build (id INT,v VARIANT,s STRING,n INT, "
                + "INDEX values_idx(v) USING INVERTED PROPERTIES('variant_index_scope'='values','parser'='english'),"
                + "INDEX n_idx(n) USING INVERTED) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 "
                + "PROPERTIES('replication_num'='1','inverted_index_storage_format'='SNII')");
        alterTable("ALTER TABLE test.values_build ADD INDEX s_idx(s) USING INVERTED "
                + "PROPERTIES('parser'='english')", connectContext);
        waitAlterJobDone(Env.getCurrentEnv().getSchemaChangeHandler().getAlterJobsV2());
        jobSize++;
        Exception local = Assertions.assertThrows(Exception.class,
                () -> executeNereidsSql("BUILD INDEX s_idx ON test.values_build"));
        Assertions.assertTrue(local.getMessage().contains(
                "BUILD INDEX is not supported on a table with a VARIANT values index"), local.getMessage());
        try (MockedStatic<Config> config = Mockito.mockStatic(Config.class, Mockito.CALLS_REAL_METHODS)) {
            config.when(Config::isCloudMode).thenReturn(true);
            Exception cloud = Assertions.assertThrows(Exception.class,
                    () -> executeNereidsSql("BUILD INDEX ON test.values_build"));
            Assertions.assertTrue(cloud.getMessage().contains(
                    "BUILD INDEX is not supported on a table with a VARIANT values index"), cloud.getMessage());
        }
    }

    @Test
    public void testDropIndexOnPartitionRejectsVariantColumnIndexes() throws Exception {
        createTable("CREATE TABLE test.variant_partition_drop (id INT, v VARIANT<MATCH_NAME 'a':STRING>, s STRING, "
                + "INDEX v_idx(v) USING INVERTED, "
                + "INDEX a_idx(v) USING INVERTED PROPERTIES('field_pattern'='a', 'parser'='english'), "
                + "INDEX s_idx(s) USING INVERTED) "
                + "DUPLICATE KEY(id) PARTITION BY RANGE(id) "
                + "(PARTITION p1 VALUES LESS THAN (10), PARTITION p2 VALUES LESS THAN (MAXVALUE)) "
                + "DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES('replication_num'='1')");
        OlapTable table = (OlapTable) Env.getCurrentInternalCatalog().getDbOrMetaException("test")
                .getTableOrMetaException("variant_partition_drop", Table.TableType.OLAP);
        for (String indexName : List.of("v_idx", "a_idx")) {
            Exception error = Assertions.assertThrows(Exception.class, () -> executeNereidsSql(
                    "DROP INDEX " + indexName + " ON test.variant_partition_drop PARTITION (p1)"));
            Assertions.assertTrue(error.getMessage().contains("DROP INDEX ON PARTITION is not supported for index "
                    + indexName + " on VARIANT column v"), error.getMessage());
        }
        Assertions.assertTrue(Env.getCurrentEnv().getSchemaChangeHandler().getIndexChangeJobs().values().stream()
                .noneMatch(job -> job.getTableId() == table.getId()));
        // An index on a non-VARIANT column of the same table can still be dropped from a partition.
        executeNereidsSql("DROP INDEX s_idx ON test.variant_partition_drop PARTITION (p1)");
        Assertions.assertTrue(Env.getCurrentEnv().getSchemaChangeHandler().getIndexChangeJobs().values().stream()
                .anyMatch(job -> job.getTableId() == table.getId()));
        Assertions.assertEquals(3, table.getIndexes().size());
    }

    @Test
    public void testWithChangelogSchemaChangeNoHistoricalValue() throws Exception {
        String tableName = "changelog_no_hist";
        String create = "CREATE TABLE IF NOT EXISTS test." + tableName + " (\n"
                + "k1 INT NOT NULL,\n"
                + "v1 INT\n"
                + ")\n"
                + "UNIQUE KEY(k1)\n"
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                + "PROPERTIES('replication_num'='1','light_schema_change'='true',"
                + "'enable_unique_key_merge_on_write'='true',"
                + "'changelog.enable'='true','changelog.need_historical_value'='false');";
        createTableWithChangelog(create);

        Database db = Env.getCurrentInternalCatalog().getDbOrMetaException("test");
        OlapTable tbl = (OlapTable) db.getTableOrMetaException(tableName, Table.TableType.OLAP);

        List<String> cols = tbl.getChangelogIndexMeta().getSchema(true).stream().map(Column::getName)
                .collect(Collectors.toList());
        Assertions.assertFalse(cols.contains(Column.generateBeforeColName("v1")));

        // single add column
        alterTable("ALTER TABLE test." + tableName + " ADD COLUMN v2 INT AFTER v1", connectContext);
        jobSize++;
        waitAlterJobDone(Env.getCurrentEnv().getSchemaChangeHandler().getAlterJobsV2());

        cols = tbl.getChangelogIndexMeta().getSchema(true).stream().map(Column::getName).collect(Collectors.toList());
        Assertions.assertEquals(2, cols.indexOf("v2"));
        Assertions.assertEquals(3, cols.indexOf(Column.CHANGELOG_TSO_COL));
        Assertions.assertEquals(4, cols.indexOf(Column.CHANGELOG_LSN_COL));
        Assertions.assertFalse(cols.contains(Column.generateBeforeColName("v2")));

        // multiple add column clauses in one ALTER
        alterTable("ALTER TABLE test." + tableName
                + " ADD COLUMN v3 INT AFTER v2, ADD COLUMN v4 INT AFTER v3", connectContext);
        jobSize++;
        waitAlterJobDone(Env.getCurrentEnv().getSchemaChangeHandler().getAlterJobsV2());

        cols = tbl.getChangelogIndexMeta().getSchema(true).stream().map(Column::getName).collect(Collectors.toList());
        Assertions.assertEquals(3, cols.indexOf("v3"));
        Assertions.assertEquals(4, cols.indexOf("v4"));
        Assertions.assertEquals(5, cols.indexOf(Column.CHANGELOG_TSO_COL));
        Assertions.assertEquals(6, cols.indexOf(Column.CHANGELOG_LSN_COL));
        Assertions.assertFalse(cols.contains(Column.generateBeforeColName("v3")));
        Assertions.assertFalse(cols.contains(Column.generateBeforeColName("v4")));

        // AddColumnsOp: ADD COLUMN (colDef1, colDef2)
        alterTable("ALTER TABLE test." + tableName + " ADD COLUMN (v5 INT, v6 INT)", connectContext);
        jobSize++;
        waitAlterJobDone(Env.getCurrentEnv().getSchemaChangeHandler().getAlterJobsV2());

        cols = tbl.getChangelogIndexMeta().getSchema(true).stream().map(Column::getName).collect(Collectors.toList());
        Assertions.assertEquals(5, cols.indexOf("v5"));
        Assertions.assertEquals(6, cols.indexOf("v6"));
        Assertions.assertEquals(7, cols.indexOf(Column.CHANGELOG_TSO_COL));
        Assertions.assertEquals(8, cols.indexOf(Column.CHANGELOG_LSN_COL));
        Assertions.assertFalse(cols.contains(Column.generateBeforeColName("v5")));
        Assertions.assertFalse(cols.contains(Column.generateBeforeColName("v6")));

        // drop column
        alterTable("ALTER TABLE test." + tableName + " DROP COLUMN v6", connectContext);
        jobSize++;
        waitAlterJobDone(Env.getCurrentEnv().getSchemaChangeHandler().getAlterJobsV2());

        cols = tbl.getChangelogIndexMeta().getSchema(true).stream().map(Column::getName).collect(Collectors.toList());
        Assertions.assertFalse(cols.contains("v6"));
        Assertions.assertEquals(6, cols.indexOf(Column.CHANGELOG_TSO_COL));
        Assertions.assertEquals(7, cols.indexOf(Column.CHANGELOG_LSN_COL));
    }

    @Test
    public void testWithChangelogSchemaChangeWithHistoricalValue() throws Exception {
        String tableName = "changelog_hist";
        String create = "CREATE TABLE IF NOT EXISTS test." + tableName + " (\n"
                + "k1 INT NOT NULL,\n"
                + "v1 INT\n"
                + ")\n"
                + "UNIQUE KEY(k1)\n"
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                + "PROPERTIES('replication_num'='1','light_schema_change'='true',"
                + "'enable_unique_key_merge_on_write'='true',"
                + "'changelog.enable'='true','changelog.need_historical_value'='true');";
        createTableWithChangelog(create);

        Database db = Env.getCurrentInternalCatalog().getDbOrMetaException("test");
        OlapTable tbl = (OlapTable) db.getTableOrMetaException(tableName, Table.TableType.OLAP);

        List<String> cols = tbl.getChangelogIndexMeta().getSchema(true).stream().map(Column::getName)
                .collect(Collectors.toList());
        Assertions.assertTrue(cols.contains(Column.generateBeforeColName("v1")));

        // single add column
        alterTable("ALTER TABLE test." + tableName + " ADD COLUMN v2 INT AFTER v1", connectContext);
        jobSize++;
        waitAlterJobDone(Env.getCurrentEnv().getSchemaChangeHandler().getAlterJobsV2());

        cols = tbl.getChangelogIndexMeta().getSchema(true).stream().map(Column::getName).collect(Collectors.toList());
        Assertions.assertEquals(2, cols.indexOf("v2"));
        Assertions.assertTrue(cols.contains(Column.generateBeforeColName("v2")));
        Assertions.assertEquals(cols.indexOf(Column.generateBeforeColName("v1")) + 1,
                cols.indexOf(Column.generateBeforeColName("v2")));

        // multiple add column clauses in one ALTER
        alterTable("ALTER TABLE test." + tableName
                + " ADD COLUMN v3 INT AFTER v2, ADD COLUMN v4 INT AFTER v3", connectContext);
        jobSize++;
        waitAlterJobDone(Env.getCurrentEnv().getSchemaChangeHandler().getAlterJobsV2());

        cols = tbl.getChangelogIndexMeta().getSchema(true).stream().map(Column::getName).collect(Collectors.toList());
        Assertions.assertEquals(3, cols.indexOf("v3"));
        Assertions.assertEquals(4, cols.indexOf("v4"));
        Assertions.assertTrue(cols.contains(Column.generateBeforeColName("v3")));
        Assertions.assertTrue(cols.contains(Column.generateBeforeColName("v4")));
        Assertions.assertEquals(cols.indexOf(Column.generateBeforeColName("v2")) + 1,
                cols.indexOf(Column.generateBeforeColName("v3")));
        Assertions.assertEquals(cols.indexOf(Column.generateBeforeColName("v3")) + 1,
                cols.indexOf(Column.generateBeforeColName("v4")));

        // AddColumnsOp: ADD COLUMN (colDef1, colDef2)
        alterTable("ALTER TABLE test." + tableName + " ADD COLUMN (v5 INT, v6 INT)", connectContext);
        jobSize++;
        waitAlterJobDone(Env.getCurrentEnv().getSchemaChangeHandler().getAlterJobsV2());

        cols = tbl.getChangelogIndexMeta().getSchema(true).stream().map(Column::getName).collect(Collectors.toList());
        Assertions.assertEquals(5, cols.indexOf("v5"));
        Assertions.assertEquals(6, cols.indexOf("v6"));
        Assertions.assertTrue(cols.contains(Column.generateBeforeColName("v5")));
        Assertions.assertTrue(cols.contains(Column.generateBeforeColName("v6")));
        Assertions.assertEquals(cols.indexOf(Column.generateBeforeColName("v4")) + 1,
                cols.indexOf(Column.generateBeforeColName("v5")));
        Assertions.assertEquals(cols.indexOf(Column.generateBeforeColName("v5")) + 1,
                cols.indexOf(Column.generateBeforeColName("v6")));

        // drop column
        alterTable("ALTER TABLE test." + tableName + " DROP COLUMN v6", connectContext);
        jobSize++;
        waitAlterJobDone(Env.getCurrentEnv().getSchemaChangeHandler().getAlterJobsV2());
        cols = tbl.getChangelogIndexMeta().getSchema(true).stream().map(Column::getName).collect(Collectors.toList());
        Assertions.assertFalse(cols.contains("v6"));
        Assertions.assertFalse(cols.contains(Column.generateBeforeColName("v6")));

        // enable hidden sequence column should not pollute changelog schema
        alterTable("ALTER TABLE test." + tableName
                + " ENABLE FEATURE \"SEQUENCE_LOAD\" WITH PROPERTIES (\"function_column.sequence_type\" = \"int\")",
                connectContext);
        jobSize++;
        waitAlterJobDone(Env.getCurrentEnv().getSchemaChangeHandler().getAlterJobsV2());

        Assertions.assertTrue(tbl.getBaseSchema(true).stream().anyMatch(Column::isSequenceColumn));
        cols = tbl.getChangelogIndexMeta().getSchema(true).stream().map(Column::getName).collect(Collectors.toList());
        Assertions.assertFalse(cols.contains(Column.SEQUENCE_COL));
        Assertions.assertFalse(cols.contains(Column.generateBeforeColName(Column.SEQUENCE_COL)));
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testAlterCompactionSettingSkipsChangelogTablets() throws Exception {
        String tableName = "changelog_compaction_setting";
        String create = "CREATE TABLE IF NOT EXISTS test." + tableName + " (\n"
                + "k1 INT NOT NULL,\n"
                + "v1 INT\n"
                + ")\n"
                + "DUPLICATE KEY(k1)\n"
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                + "PROPERTIES('replication_num'='1','changelog.enable'='true');";
        createTableWithChangelog(create);

        Database db = Env.getCurrentInternalCatalog().getDbOrMetaException("test");
        OlapTable tbl = (OlapTable) db.getTableOrMetaException(tableName, Table.TableType.OLAP);
        Set<Long> dataTabletIds = Sets.newHashSet();
        Set<Long> changelogTabletIds = Sets.newHashSet();
        for (Partition partition : tbl.getPartitions()) {
            for (MaterializedIndex index : partition.getMaterializedIndices(IndexExtState.VISIBLE, true)) {
                (index.isChangelog() ? changelogTabletIds : dataTabletIds).addAll(index.getTabletIdsInOrder());
            }
        }
        Assertions.assertFalse(changelogTabletIds.isEmpty());

        // Build the update tasks without sending them, and record the tablets they are for.
        Set<Long> updatedTabletIds = Sets.newHashSet();
        boolean originalRunningUnitTest = FeConstants.runningUnitTest;
        FeConstants.runningUnitTest = true;
        try (MockedConstruction<UpdateTabletMetaInfoTask> ignored = Mockito.mockConstruction(
                UpdateTabletMetaInfoTask.class, (task, context) -> {
                    for (Pair<Long, Integer> tablet : (Set<Pair<Long, Integer>>) context.arguments().get(1)) {
                        updatedTabletIds.add(tablet.first);
                    }
                })) {
            alterTable("ALTER TABLE test." + tableName + " SET ('compaction_policy' = 'time_series')",
                    connectContext);
            Assertions.assertEquals(dataTabletIds, updatedTabletIds);

            updatedTabletIds.clear();
            alterTable("ALTER TABLE test." + tableName + " SET ('time_series_compaction_goal_size_mbytes' = '2048')",
                    connectContext);
            Assertions.assertEquals(dataTabletIds, updatedTabletIds);

            // Other tablet meta still goes to the changelog tablets.
            updatedTabletIds.clear();
            alterTable("ALTER TABLE test." + tableName + " SET ('disable_auto_compaction' = 'true')",
                    connectContext);
            Assertions.assertEquals(Sets.union(dataTabletIds, changelogTabletIds), updatedTabletIds);
        } finally {
            FeConstants.runningUnitTest = originalRunningUnitTest;
        }
    }

    @Test
    public void testModifyTableLightSchemaChangeReplayNormalizesBfColumns() throws Exception {
        String tableName = "sc_replay_bf_case";
        dropTable("test." + tableName, false);
        createTable("CREATE TABLE test." + tableName + " (\n"
                + "k1 INT,\n"
                + "v1 STRING\n"
                + ") ENGINE=OLAP\n"
                + "DUPLICATE KEY(k1)\n"
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                + "PROPERTIES ('replication_num' = '1', 'light_schema_change' = 'true', "
                + "'bloom_filter_columns' = 'k1');");

        Database db = Env.getCurrentInternalCatalog().getDbOrMetaException("test");
        OlapTable table = (OlapTable) db.getTableOrMetaException(tableName, Table.TableType.OLAP);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();

        LinkedList<Column> alteredSchema = table.getBaseSchema().stream()
                .map(Column::new)
                .collect(Collectors.toCollection(LinkedList::new));
        alteredSchema.add(new Column("v2", ScalarType.createType(PrimitiveType.INT),
                false, AggregateType.NONE, "0", ""));

        Map<Long, LinkedList<Column>> indexSchemaMap = Maps.newHashMap();
        indexSchemaMap.put(table.getBaseIndexId(), alteredSchema);
        long replayJobId = Env.getCurrentEnv().getNextId();

        table.writeLock();
        try {
            table.setBloomFilterInfo(Sets.newHashSet("K1"), table.getBfFpp());
            schemaChangeHandler.modifyTableLightSchemaChange("", db, table, indexSchemaMap, table.getIndexes(),
                    null, false, replayJobId, true, Maps.newHashMap());

            Assertions.assertNotNull(table.getColumn("v2"));
            Assertions.assertEquals(Sets.newHashSet("k1"), table.getCopiedBfColumns());
        } finally {
            table.writeUnlock();
            schemaChangeHandler.getAlterJobsV2().remove(replayJobId);
            schemaChangeHandler.runnableSchemaChangeJobV2.remove(replayJobId);
        }
    }

    @Test
    public void testCreateJobRejectsUnchangedBfColumnsAndFpp() throws Exception {
        String tableName = "sc_bf_unchanged_cols_fpp";
        dropTable("test." + tableName, false);
        createTable("CREATE TABLE test." + tableName + " (\n"
                + "k1 INT,\n"
                + "v1 STRING\n"
                + ") ENGINE=OLAP\n"
                + "DUPLICATE KEY(k1)\n"
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                + "PROPERTIES ('replication_num' = '1', 'light_schema_change' = 'true', "
                + "'bloom_filter_columns' = 'k1', 'bloom_filter_fpp' = '0.05');");

        Database db = Env.getCurrentInternalCatalog().getDbOrMetaException("test");
        OlapTable table = (OlapTable) db.getTableOrMetaException(tableName, Table.TableType.OLAP);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();

        Map<Long, LinkedList<Column>> indexSchemaMap = Maps.newHashMap();
        indexSchemaMap.put(table.getBaseIndexId(), table.getBaseSchema().stream()
                .map(Column::new)
                .collect(Collectors.toCollection(LinkedList::new)));

        // This unit test invokes createJob() directly because SQL ALTER TABLE SET with both
        // bloom_filter_columns and bloom_filter_fpp is rejected earlier by property validation.
        // The goal here is to hit SchemaChangeHandler's "columns: yes, fpp: yes, nothing changed"
        // branch and verify the exact no-change exception.
        Map<String, String> properties = Maps.newHashMap();
        properties.put("bloom_filter_columns", "k1");
        properties.put("bloom_filter_fpp", "0.05");

        DdlException exception = Assertions.assertThrows(DdlException.class,
                () -> Deencapsulation.invoke(schemaChangeHandler, "createJob", "",
                        db.getId(), table, indexSchemaMap, properties, table.getIndexes(), Maps.newHashMap()));
        Assertions.assertTrue(exception.getMessage().contains("Bloom filter index has no change"),
                exception.getMessage());
    }

    @Test
    public void testWithChangelogOpNotSupported() throws Exception {
        // 1) MODIFY COLUMN not supported
        String tableName = "changelog_mod";
        String create = "CREATE TABLE IF NOT EXISTS test." + tableName + " (\n"
                + "k1 INT NOT NULL,\n"
                + "v1 INT\n"
                + ")\n"
                + "UNIQUE KEY(k1)\n"
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                + "PROPERTIES('replication_num'='1','light_schema_change'='true',"
                + "'enable_unique_key_merge_on_write'='true',"
                + "'changelog.enable'='true','changelog.need_historical_value'='false');";
        createTableWithChangelog(create);
        expectException("ALTER TABLE test." + tableName + " MODIFY COLUMN v1 BIGINT", "Table With changelog");

        // 1b) RENAME COLUMN / REORDER COLUMNS are not allowed on changelog tables either.
        // This matters for IVM: dropping a column an MV references invalidates the IVM baseline, so
        // every other way of changing a referenced column has to be rejected here. If one of them
        // were ever allowed, it would become a new way to leave an MV stale without being noticed.
        expectException("ALTER TABLE test." + tableName + " RENAME COLUMN v1 TO v1_renamed",
                "Table With changelog");
        expectException("ALTER TABLE test." + tableName + " ORDER BY (k1, v1)", "Table With changelog");

        // 2) VARIANT is supported
        String createVariant = "CREATE TABLE test.changelog_variant (k1 INT NOT NULL, v1 VARIANT) "
                + "UNIQUE KEY(k1) DISTRIBUTED BY HASH(k1) BUCKETS 1 "
                + "PROPERTIES('replication_num'='1','light_schema_change'='true',"
                + "'enable_unique_key_merge_on_write'='true',"
                + "'changelog.enable'='true');";
        createTableWithChangelog(createVariant);

        String tableName2 = "changelog_add_variant";
        String create2 = "CREATE TABLE test." + tableName2 + " (k1 INT NOT NULL, v1 INT) "
                + "UNIQUE KEY(k1) DISTRIBUTED BY HASH(k1) BUCKETS 1 "
                + "PROPERTIES('replication_num'='1','light_schema_change'='true',"
                + "'enable_unique_key_merge_on_write'='true',"
                + "'changelog.enable'='true');";
        createTableWithChangelog(create2);
        alterTable("ALTER TABLE test." + tableName2 + " ADD COLUMN v2 VARIANT", connectContext);
        jobSize++;
        waitAlterJobDone(Env.getCurrentEnv().getSchemaChangeHandler().getAlterJobsV2());
        // a VARIANT in doc mode is supported too
        alterTable("ALTER TABLE test." + tableName2 + " ADD COLUMN v3 VARIANT<PROPERTIES("
                + "\"variant_enable_doc_mode\" = \"true\")>", connectContext);
        jobSize++;
        waitAlterJobDone(Env.getCurrentEnv().getSchemaChangeHandler().getAlterJobsV2());
        createTableWithChangelog("CREATE TABLE test.changelog_doc_variant (k1 INT NOT NULL, "
                + "v1 VARIANT<PROPERTIES(\"variant_enable_doc_mode\" = \"true\")>) "
                + "UNIQUE KEY(k1) DISTRIBUTED BY HASH(k1) BUCKETS 1 "
                + "PROPERTIES('replication_num'='1','light_schema_change'='true',"
                + "'enable_unique_key_merge_on_write'='true','changelog.enable'='true');");
        // a VARIANT on a table with changelog can not enable nested group
        Exception nestedGroupError = Assertions.assertThrows(Exception.class, () -> createTableWithChangelog(
                "CREATE TABLE test.changelog_bad_variant (k1 INT NOT NULL, "
                + "v1 VARIANT<PROPERTIES(\"variant_enable_nested_group\" = \"true\")>) "
                + "UNIQUE KEY(k1) DISTRIBUTED BY HASH(k1) BUCKETS 1 "
                + "PROPERTIES('replication_num'='1','light_schema_change'='true',"
                + "'enable_unique_key_merge_on_write'='true','changelog.enable'='true');"));
        Assertions.assertTrue(nestedGroupError.getMessage().contains(
                "nested group can't be created on table with changelog"), nestedGroupError.getMessage());
        // ADD COLUMN rejects it too
        expectException("ALTER TABLE test." + tableName2 + " ADD COLUMN v4 VARIANT<PROPERTIES("
                + "\"variant_enable_nested_group\" = \"true\")>",
                "can't add variant column with nested group on table with changelog");

        // 3) AUTO_INCREMENT not supported
        String createAutoinc = "CREATE TABLE test.changelog_autoinc (k1 BIGINT NOT NULL AUTO_INCREMENT, v1 INT) "
                + "UNIQUE KEY(k1) DISTRIBUTED BY HASH(k1) BUCKETS 1 "
                + "PROPERTIES('replication_num'='1','light_schema_change'='true',"
                + "'enable_unique_key_merge_on_write'='true',"
                + "'changelog.enable'='true');";
        try {
            createTableWithChangelog(createAutoinc);
            Assertions.fail("Expected exception for AUTO_INCREMENT column");
        } catch (Exception e) {
            Assertions.assertTrue(e.getMessage().toLowerCase().contains("auto"));
        }
    }

    @Test
    public void testWithChangelogPartitionOps() throws Exception {
        String tableName = "changelog_part";
        String create = "CREATE TABLE IF NOT EXISTS test." + tableName + " (\n"
                + "k1 INT NOT NULL\n"
                + ")\n"
                + "DUPLICATE KEY(k1)\n"
                + "PARTITION BY RANGE(k1) (\n"
                + "PARTITION p1 VALUES LESS THAN (\"10\"),\n"
                + "PARTITION p2 VALUES LESS THAN (\"20\")\n"
                + ")\n"
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                + "PROPERTIES('replication_num'='1','changelog.enable'='true');";
        createTableWithChangelog(create);

        alterTable("ALTER TABLE test." + tableName + " ADD PARTITION p3 VALUES LESS THAN (\"30\")",
                connectContext);
        alterTable("ALTER TABLE test." + tableName
                        + " ADD TEMPORARY PARTITION tp1 VALUES LESS THAN (\"10\")",
                connectContext);
        alterTable("ALTER TABLE test." + tableName
                        + " REPLACE PARTITION (p1) WITH TEMPORARY PARTITION (tp1)",
                connectContext);
        alterTable("ALTER TABLE test." + tableName + " DROP PARTITION p2", connectContext);
    }

    @Test
    public void testReplaceTableWithChangelog() throws Exception {
        String target = "CREATE TABLE test.changelog_replace_target (k1 INT) "
                + "DUPLICATE KEY(k1) DISTRIBUTED BY HASH(k1) BUCKETS 1 "
                + "PROPERTIES('replication_num'='1','changelog.enable'='true');";
        String source = "CREATE TABLE test.changelog_replace_source (k1 INT) "
                + "DUPLICATE KEY(k1) DISTRIBUTED BY HASH(k1) BUCKETS 1 "
                + "PROPERTIES('replication_num'='1');";
        createTableWithChangelog(target);
        createTable(source);
        String alterStmt = "ALTER TABLE test.changelog_replace_target REPLACE WITH TABLE "
                + "changelog_replace_source PROPERTIES('swap' = 'true')";
        alterTable(alterStmt, connectContext);
        waitAlterJobDone(Env.getCurrentEnv().getSchemaChangeHandler().getAlterJobsV2());
    }

    // In this test we should cover this following cases:
    //  Positive Test Case
    //    3.1 add sub-column
    //    3.2 add sub-columns
    //    3.3 add sub-column + lengthen sub-varchar-column
    //  Negative Test Case
    //    3.4 add sub-column + re-order struct-column
    //    3.5 reduce sub-column
    //    3.6 reduce sub-columns
    //    3.7 add sub-column + shorten sub-varchar-column
    //    3.8 change struct to other type
    //    3.9 add sub-column + duplicate sub-column name
    //    3.10 add sub-column + change origin sub-column name
    //    3.11 add sub-column + change origin sub-column type
    //    3.12 add sub-column with json/variant
    // ------------------------- Positive Test Case -------------------------
    private void testAddSingleSubColumn(OlapTable tbl, String tableName, String defaultValue) throws Exception {
        String alterStmt = "ALTER TABLE test." + tableName + " MODIFY COLUMN c_s STRUCT<col:VARCHAR(10), col1:INT> "
                + defaultValue;
        executeAlterAndVerify(alterStmt, tbl, "STRUCT<col:varchar(10),col1:int>", 3, "c_s");
    }

    private void testAddNestedStructSubColumn(OlapTable tbl, String tableName, String defaultValue) throws Exception {
        // origin c_s_s : struct<s1:struct<a:int>, s2:struct<a:array<struct<a:int>>>>
        // case1. add s1 sub-column : struct<s1:struct<a:int, b:double>, s2:struct<a:array<struct<a:int>>>>
        // case2. add s2 sub-column : struct<s1:struct<a:int,b:double>, s2:struct<a:array<struct<a:int>>, b:double>>
        // case3. add s2.a sub-column : struct<s1:struct<a:int,b:double>,s2:struct<a:array<struct<a:int,b:double>>,b:double>>
        // case4. add multiple sub-columns : struct<s1:struct<a:int,b:double,c:varchar(10)>,s2:struct<a:array<struct<a:int,b:double,c:varchar(10)>>,b:double,c:varchar(10)>,c:varchar(10)>
        String alterStmt = "ALTER TABLE test." + tableName + " MODIFY COLUMN c_s_s "
                + "struct<s1:struct<a:int,b:double>,s2:struct<a:array<struct<a:int>>>> " + defaultValue;
        executeAlterAndVerify(alterStmt, tbl,
                "struct<s1:struct<a:int,b:double>,s2:struct<a:array<struct<a:int>>>>", 4, "c_s_s");
        alterStmt = "ALTER TABLE test." + tableName + " MODIFY COLUMN c_s_s "
                + "struct<s1:struct<a:int,b:double>, s2:struct<a:array<struct<a:int>>,b:double>> " + defaultValue;
        executeAlterAndVerify(alterStmt, tbl,
                "struct<s1:struct<a:int,b:double>,s2:struct<a:array<struct<a:int>>,b:double>>", 5, "c_s_s");
        alterStmt = "ALTER TABLE test." + tableName + " MODIFY COLUMN c_s_s "
                + "struct<s1:struct<a:int,b:double>, s2:struct<a:array<struct<a:int, b:double>>,b:double>> "
                + defaultValue;
        executeAlterAndVerify(alterStmt, tbl,
                "struct<s1:struct<a:int,b:double>,s2:struct<a:array<struct<a:int,b:double>>,b:double>>", 6, "c_s_s");
        alterStmt = "ALTER TABLE test." + tableName + " MODIFY COLUMN c_s_s "
                + "struct<s1:struct<a:int,b:double,c:varchar(10)>,s2:struct<a:array<struct<a:int,b:double,c:varchar(10)>>,b:double,c:varchar(10)>,c:varchar(10)> "
                + defaultValue;
        executeAlterAndVerify(alterStmt, tbl,
                "struct<s1:struct<a:int,b:double,c:varchar(10)>,s2:struct<a:array<struct<a:int,b:double,c:varchar(10)>>,b:double,c:varchar(10)>,c:varchar(10)>",
                7, "c_s_s");
    }

    private void testAddMultipleSubColumns(OlapTable tbl, String tableName, String defaultValue) throws Exception {
        String alterStmt = "ALTER TABLE test." + tableName + " MODIFY COLUMN c_s STRUCT<col:VARCHAR(10), "
                + "col1:INT, col2:DECIMAL(10,2), col3:DATETIME> " + defaultValue;
        executeAlterAndVerify(alterStmt, tbl,
                "struct<col:varchar(10),col1:int,col2:decimalv3(10,2),col3:datetimev2(0)>", 8, "c_s");
    }

    private void testLengthenVarcharSubColumn(OlapTable tbl, String tableName, String defaultValue) throws Exception {
        String alterStmt = "ALTER TABLE test." + tableName
                + " MODIFY COLUMN c_s STRUCT<col:VARCHAR(30),col1:int,col2:decimal(10,2),col3:datetime,col4:string> "
                + defaultValue;
        executeAlterAndVerify(alterStmt, tbl,
                "struct<col:varchar(30),col1:int,col2:decimalv3(10,2),col3:datetimev2(0),col4:text>", 9, "c_s");
    }

    // ------------------------- Negative Test Case -------------------------
    private void testReduceSubColumns(String defaultValue, String tableName) {
        String alterStmt = "ALTER TABLE test." + tableName + " MODIFY COLUMN c_s STRUCT<col:VARCHAR(10)> "
                + defaultValue;
        expectException(alterStmt, "Cannot reduce struct fields");
    }

    private void testShortenVarcharSubColumn(String defaultValue, String tableName) {
        String alterStmt = "ALTER TABLE test." + tableName
                + " MODIFY COLUMN c_s struct<col:varchar(10),col1:int,col2:decimalv3(10,2),col3:datetimev2(0),col4:string> "
                + defaultValue;
        expectException(alterStmt, "Shorten type length is prohibited");
    }

    private void testChangeStructToOtherType(String defaultValue, String tableName) {
        String alterStmt = "ALTER TABLE test." + tableName + " MODIFY COLUMN c_s VARCHAR(100) " + defaultValue;
        expectException(alterStmt, "Can not change");
    }

    private void testDuplicateSubColumnName(String defaultValue, String tableName) {
        String alterStmt = "ALTER TABLE test." + tableName + " MODIFY COLUMN c_s STRUCT<col:VARCHAR(10), col:INT> "
                + defaultValue;
        expectException(alterStmt, "Duplicate field name");
    }

    private void testChangeExistingSubColumnName(String defaultValue, String tableName) {
        String alterStmt = "ALTER TABLE test." + tableName
                + " MODIFY COLUMN c_s struct<col6:varchar(30),"
                + "col1:int,col2:decimalv3(10,2),col3:datetimev2(0),col4:text> "
                + defaultValue;
        expectException(alterStmt, "Cannot rename");
    }

    private void testChangeExistingSubColumnType(String defaultValue, String tableName) {
        String alterStmt = "ALTER TABLE test." + tableName
                + " MODIFY COLUMN c_s struct<col:varchar(30),col1:varchar(10),col2:decimalv3(10,2),col3:datetimev2(0),col4:text> "
                + defaultValue;
        expectException(alterStmt, "Cannot change");
    }

    private void testAddUnsupportedSubColumnType(String defaultValue, String tableName) {
        String alterStmtJson = "ALTER TABLE test." + tableName
                + " MODIFY COLUMN c_s struct<col:varchar(30),col1:varchar(10),col2:decimalv3(10,2),col3:datetimev2(0),col4:text,col5:json> "
                + defaultValue;
        expectException(alterStmtJson, "STRUCT unsupported sub-type");
        String alterStmtVariant = "ALTER TABLE test." + tableName
                + " MODIFY COLUMN c_s struct<col:varchar(30),col1:varchar(10),col2:decimalv3(10,2),col3:datetimev2(0),col4:text,col5:variant> "
                + defaultValue;
        expectException(alterStmtVariant, "STRUCT unsupported sub-type");
    }

    @Test
    public void testModifyStructColumn() throws Exception {
        // loop for all tables to add struct column
        String[] tableNames = {"sc_agg_s", "sc_uniq_s", "sc_dup_s"};
        String[] defaultValues = {"REPLACE_IF_NOT_NULL", "NULL", "NULL"};
        for (int i = 0; i < tableNames.length; i++) {
            String tableName = tableNames[i];
            String defaultVal = defaultValues[i];
            Database db = Env.getCurrentInternalCatalog().getDbOrMetaException("test");
            OlapTable tbl = (OlapTable) db.getTableOrMetaException(tableName, Table.TableType.OLAP);
            // add struct column
            String addValColStmtStr = "alter table test." + tableName + " add column c_s struct<col:varchar(10)> "
                    + defaultVal;
            alterTable(addValColStmtStr, connectContext);
            // check alter job, do not create job
            Map<Long, AlterJobV2> alterJobs = Env.getCurrentEnv().getSchemaChangeHandler().getAlterJobsV2();
            jobSize++;
            waitAlterJobDone(alterJobs);
            // add struct column
            // support nested struct can also be support add sub-column
            addValColStmtStr = "alter table test." + tableName
                    + " add column c_s_s struct<s1:struct<a:int>, s2:struct<a:array<struct<a:int>>>> "
                    + defaultVal;
            alterTable(addValColStmtStr, connectContext);
            // check alter job, do not create job
            alterJobs = Env.getCurrentEnv().getSchemaChangeHandler().getAlterJobsV2();
            jobSize++;
            waitAlterJobDone(alterJobs);

            // positive test
            testAddSingleSubColumn(tbl, tableName, defaultVal);
            testAddNestedStructSubColumn(tbl, tableName, defaultVal);
            testAddMultipleSubColumns(tbl, tableName, defaultVal);
            testLengthenVarcharSubColumn(tbl, tableName, defaultVal);

            // negative test
            testReduceSubColumns(defaultVal, tableName);
            testShortenVarcharSubColumn(defaultVal, tableName);
            testChangeStructToOtherType(defaultVal, tableName);
            testDuplicateSubColumnName(defaultVal, tableName);
            testChangeExistingSubColumnName(defaultVal, tableName);
            testChangeExistingSubColumnType(defaultVal, tableName);
            testAddUnsupportedSubColumnType(defaultVal, tableName);
        }
    }

    @Test
    public void testAddVariantColumnWithLightSchemaChangeDisabled() throws Exception {
        String tableName = "sc_variant_no_lsc";
        dropTable("test." + tableName, false);
        String createTableStmt = "CREATE TABLE test." + tableName + " (\n"
                + "id INT,\n"
                + "name VARCHAR(10)\n"
                + ") DUPLICATE KEY(id)\n"
                + "DISTRIBUTED BY HASH(id) BUCKETS 1\n"
                + "PROPERTIES ('replication_num' = '1', 'light_schema_change' = 'false');";
        createTable(createTableStmt);

        String alterStmt = "ALTER TABLE test." + tableName + " ADD COLUMN v VARIANT";
        expectException(alterStmt, "Variant type rely on light schema change");
    }

    @Test
    public void testModifyColumnToVariantWithLightSchemaChangeDisabled() throws Exception {
        String tableName = "sc_variant_modify_no_lsc";
        dropTable("test." + tableName, false);
        String createTableStmt = "CREATE TABLE test." + tableName + " (\n"
                + "id INT,\n"
                + "v VARIANT\n"
                + ") DUPLICATE KEY(id)\n"
                + "DISTRIBUTED BY HASH(id) BUCKETS 1\n"
                + "PROPERTIES ('replication_num' = '1', 'light_schema_change' = 'true');";
        createTable(createTableStmt);

        Database db = Env.getCurrentInternalCatalog().getDbOrMetaException("test");
        OlapTable tbl = (OlapTable) db.getTableOrMetaException(tableName, Table.TableType.OLAP);
        tbl.writeLock();
        try {
            tbl.setEnableLightSchemaChange(false);
        } finally {
            tbl.writeUnlock();
        }

        String alterStmt = "ALTER TABLE test." + tableName + " MODIFY COLUMN v VARIANT";
        expectException(alterStmt, "Variant type rely on light schema change");
    }

    @Test
    public void testAggAddOrDropColumn() throws Exception {
        LOG.info("dbName: {}", Env.getCurrentInternalCatalog().getDbNames());

        Database db = Env.getCurrentInternalCatalog().getDbOrMetaException("test");
        OlapTable tbl = (OlapTable) db.getTableOrMetaException("sc_agg", Table.TableType.OLAP);
        tbl.readLock();
        try {
            Assertions.assertNotNull(tbl);
            Assertions.assertEquals("Doris", tbl.getEngine());
            Assertions.assertEquals(9, tbl.getBaseSchema().size());
        } finally {
            tbl.readUnlock();
        }

        // process agg add value column schema change
        String addValColStmtStr = "alter table test.sc_agg add column new_v1 int MAX default '0'";
        alterTable(addValColStmtStr, connectContext);
        jobSize++;
        // check alter job, do not create job
        Map<Long, AlterJobV2> alterJobs = Env.getCurrentEnv().getSchemaChangeHandler().getAlterJobsV2();
        Assertions.assertEquals(jobSize, alterJobs.size());

        tbl.readLock();
        try {
            Assertions.assertEquals(10, tbl.getBaseSchema().size());
            String baseIndexName = tbl.getIndexNameById(tbl.getBaseIndexId());
            Assertions.assertEquals(baseIndexName, tbl.getName());
            MaterializedIndexMeta indexMeta = tbl.getIndexMetaByIndexId(tbl.getBaseIndexId());
            Assertions.assertNotNull(indexMeta);
            // col_unique_id 0-9
            Assertions.assertEquals(9, indexMeta.getMaxColUniqueId());
        } finally {
            tbl.readUnlock();
        }

        // process agg add key column schema change
        String addKeyColStmtStr = "alter table test.sc_agg add column new_k1 int default '1'";
        alterTable(addKeyColStmtStr, connectContext);

        // check alter job
        jobSize++;
        Assertions.assertEquals(jobSize, alterJobs.size());
        waitAlterJobDone(alterJobs);

        tbl.readLock();
        try {
            Assertions.assertEquals(11, tbl.getBaseSchema().size());
            String baseIndexName = tbl.getIndexNameById(tbl.getBaseIndexId());
            Assertions.assertEquals(baseIndexName, tbl.getName());
            MaterializedIndexMeta indexMeta = tbl.getIndexMetaByIndexId(tbl.getBaseIndexId());
            Assertions.assertNotNull(indexMeta);
        } finally {
            tbl.readUnlock();
        }

        // process agg drop value column schema change
        String dropValColStmtStr = "alter table test.sc_agg drop column new_v1";
        alterTable(dropValColStmtStr, connectContext);
        jobSize++;
        // check alter job, do not create job
        LOG.info("alterJobs:{}", alterJobs);
        Assertions.assertEquals(jobSize, alterJobs.size());

        tbl.readLock();
        try {
            Assertions.assertEquals(10, tbl.getBaseSchema().size());
            String baseIndexName = tbl.getIndexNameById(tbl.getBaseIndexId());
            Assertions.assertEquals(baseIndexName, tbl.getName());
            MaterializedIndexMeta indexMeta = tbl.getIndexMetaByIndexId(tbl.getBaseIndexId());
            Assertions.assertNotNull(indexMeta);
        } finally {
            tbl.readUnlock();
        }

        try {
            // process agg drop key column with replace schema change, expect exception.
            String dropKeyColStmtStr = "alter table test.sc_agg drop column new_k1";
            alterTable(dropKeyColStmtStr, connectContext);
            Assertions.fail();
        } catch (Exception e) {
            LOG.info(e.getMessage());
        }

        LOG.info("getIndexIdToSchema 1: {}", tbl.getIndexIdToSchema(true));

        String addRollUpStmtStr = "alter table test.sc_agg add rollup agg_rollup(user_id, max_dwell_time);";
        alterTable(addRollUpStmtStr, connectContext);
        // 2. check alter job
        Map<Long, AlterJobV2> materializedViewAlterJobs = Env.getCurrentEnv().getMaterializedViewHandler()
                .getAlterJobsV2();
        waitAlterJobDone(materializedViewAlterJobs);
        Assertions.assertEquals(1, materializedViewAlterJobs.size());

        LOG.info("getIndexIdToSchema 2: {}", tbl.getIndexIdToSchema(true));

        // process agg drop value column with rollup schema change
        String dropRollUpValColStmtStr = "alter table test.sc_agg drop column max_dwell_time";
        try {
            alterTable(dropRollUpValColStmtStr, connectContext);
            org.junit.jupiter.api.Assertions.fail();
        } catch (Exception e) {
            LOG.info("{}", e);
        }
        // check alter job, need create job
        LOG.info("alterJobs:{}", alterJobs);
        Assertions.assertEquals(jobSize, alterJobs.size());
        waitAlterJobDone(materializedViewAlterJobs);

        tbl.readLock();
        try {
            Assertions.assertEquals(10, tbl.getBaseSchema().size());
            String baseIndexName = tbl.getIndexNameById(tbl.getBaseIndexId());
            Assertions.assertEquals(baseIndexName, tbl.getName());
            MaterializedIndexMeta indexMeta = tbl.getIndexMetaByIndexId(tbl.getBaseIndexId());
            Assertions.assertNotNull(indexMeta);
        } finally {
            tbl.readUnlock();
        }

        // process agg add mul value column schema change
        String addMultiValColStmtStr
                = "alter table test.sc_agg add column new_v2 int MAX default '0', add column new_v3 int MAX default '1';";
        alterTable(addMultiValColStmtStr, connectContext);
        jobSize++;
        // check alter job, do not create job
        Assertions.assertEquals(jobSize, alterJobs.size());

        tbl.readLock();
        try {
            Assertions.assertEquals(12, tbl.getBaseSchema().size());
            String baseIndexName = tbl.getIndexNameById(tbl.getBaseIndexId());
            Assertions.assertEquals(baseIndexName, tbl.getName());
            MaterializedIndexMeta indexMeta = tbl.getIndexMetaByIndexId(tbl.getBaseIndexId());
            Assertions.assertNotNull(indexMeta);
            Assertions.assertEquals(12, indexMeta.getMaxColUniqueId());
        } finally {
            tbl.readUnlock();
        }
    }

    @Test
    public void testUniqAddOrDropColumn() throws Exception {

        LOG.info("dbName: {}", Env.getCurrentInternalCatalog().getDbNames());

        Database db = Env.getCurrentInternalCatalog().getDbOrMetaException("test");
        OlapTable tbl = (OlapTable) db.getTableOrMetaException("sc_uniq", Table.TableType.OLAP);
        tbl.readLock();
        try {
            Assertions.assertNotNull(tbl);
            Assertions.assertEquals("Doris", tbl.getEngine());
            Assertions.assertEquals(8, tbl.getBaseSchema().size());
        } finally {
            tbl.readUnlock();
        }

        // process uniq add value column schema change
        String addValColStmtStr = "alter table test.sc_uniq add column new_v1 int default '0'";
        alterTable(addValColStmtStr, connectContext);
        jobSize++;
        // check alter job, do not create job
        Map<Long, AlterJobV2> alterJobs = Env.getCurrentEnv().getSchemaChangeHandler().getAlterJobsV2();
        LOG.info("alterJobs:{}", alterJobs);
        Assertions.assertEquals(jobSize, alterJobs.size());

        tbl.readLock();
        try {
            Assertions.assertEquals(9, tbl.getBaseSchema().size());
            String baseIndexName = tbl.getIndexNameById(tbl.getBaseIndexId());
            Assertions.assertEquals(baseIndexName, tbl.getName());
            MaterializedIndexMeta indexMeta = tbl.getIndexMetaByIndexId(tbl.getBaseIndexId());
            Assertions.assertNotNull(indexMeta);
        } finally {
            tbl.readUnlock();
        }

        // process uniq drop val column schema change
        String dropValColStmtStr = "alter table test.sc_uniq drop column new_v1";
        alterTable(dropValColStmtStr, connectContext);
        jobSize++;
        // check alter job
        Assertions.assertEquals(jobSize, alterJobs.size());
        tbl.readLock();
        try {
            Assertions.assertEquals(8, tbl.getBaseSchema().size());
            String baseIndexName = tbl.getIndexNameById(tbl.getBaseIndexId());
            Assertions.assertEquals(baseIndexName, tbl.getName());
            MaterializedIndexMeta indexMeta = tbl.getIndexMetaByIndexId(tbl.getBaseIndexId());
            Assertions.assertNotNull(indexMeta);
        } finally {
            tbl.readUnlock();
        }
    }

    @Test
    public void testDupAddOrDropColumn() throws Exception {

        LOG.info("dbName: {}", Env.getCurrentInternalCatalog().getDbNames());

        Database db = Env.getCurrentInternalCatalog().getDbOrMetaException("test");
        OlapTable tbl = (OlapTable) db.getTableOrMetaException("sc_dup", Table.TableType.OLAP);
        tbl.readLock();
        try {
            Assertions.assertNotNull(tbl);
            Assertions.assertEquals("Doris", tbl.getEngine());
            Assertions.assertEquals(6, tbl.getBaseSchema().size());
        } finally {
            tbl.readUnlock();
        }

        // process uniq add value column schema change
        String addValColStmtStr = "alter table test.sc_dup add column new_v1 int default '0'";
        alterTable(addValColStmtStr, connectContext);
        jobSize++;
        // check alter job, do not create job
        Map<Long, AlterJobV2> alterJobs = Env.getCurrentEnv().getSchemaChangeHandler().getAlterJobsV2();
        LOG.info("alterJobs:{}", alterJobs);
        Assertions.assertEquals(jobSize, alterJobs.size());

        tbl.readLock();
        try {
            Assertions.assertEquals(7, tbl.getBaseSchema().size());
            String baseIndexName = tbl.getIndexNameById(tbl.getBaseIndexId());
            Assertions.assertEquals(baseIndexName, tbl.getName());
            MaterializedIndexMeta indexMeta = tbl.getIndexMetaByIndexId(tbl.getBaseIndexId());
            Assertions.assertNotNull(indexMeta);
        } finally {
            tbl.readUnlock();
        }

        // process uniq drop val column schema change
        String dropValColStmtStr = "alter table test.sc_dup drop column new_v1";
        alterTable(dropValColStmtStr, connectContext);
        jobSize++;
        // check alter job
        Assertions.assertEquals(jobSize, alterJobs.size());
        tbl.readLock();
        try {
            Assertions.assertEquals(6, tbl.getBaseSchema().size());
            String baseIndexName = tbl.getIndexNameById(tbl.getBaseIndexId());
            Assertions.assertEquals(baseIndexName, tbl.getName());
            MaterializedIndexMeta indexMeta = tbl.getIndexMetaByIndexId(tbl.getBaseIndexId());
            Assertions.assertNotNull(indexMeta);
        } finally {
            tbl.readUnlock();
        }
    }

    @Test
    public void testAddValueColumnOnAggMV() {
        OlapTable olapTable = Mockito.mock(OlapTable.class);
        Column newColumn = Mockito.mock(Column.class);
        ColumnPosition columnPosition = Mockito.mock(ColumnPosition.class);
        SchemaChangeHandler schemaChangeHandler = new SchemaChangeHandler();

        Mockito.when(olapTable.getKeysType()).thenReturn(KeysType.DUP_KEYS);
        Mockito.when(newColumn.getAggregationType()).thenReturn(null);
        MaterializedIndexMeta mockMeta = Mockito.mock(MaterializedIndexMeta.class);
        Mockito.when(olapTable.getIndexMetaByIndexId(2)).thenReturn(mockMeta);
        Mockito.when(mockMeta.getKeysType()).thenReturn(KeysType.AGG_KEYS);
        Mockito.when(newColumn.isKey()).thenReturn(false);

        try {
            Deencapsulation.invoke(schemaChangeHandler, "addColumnInternal", olapTable, newColumn, columnPosition,
                    Long.valueOf(2), Long.valueOf(1), Maps.newHashMap(), Sets.newHashSet(), false, Maps.newHashMap());
            Assertions.fail();
        } catch (Exception e) {
            System.out.println(e.getMessage());
        }

    }

    @Test
    public void testChangelogSchemaChangeKeepsHiddenKeyColumn() throws Exception {
        SchemaChangeHandler schemaChangeHandler = new SchemaChangeHandler();
        List<Column> changelogSchema = Lists.newArrayList();
        Column key = new Column("k1", PrimitiveType.INT);
        key.setIsKey(true);
        changelogSchema.add(Column.generateChangelogKeyColumn(key));
        changelogSchema.add(new Column(Column.CHANGELOG_TSO_COL, PrimitiveType.BIGINT));
        changelogSchema.add(new Column(Column.CHANGELOG_LSN_COL, PrimitiveType.BIGINT));
        changelogSchema.add(new Column(Column.CHANGELOG_OP_COL, PrimitiveType.BIGINT));

        Column hiddenKey = new Column("__DORIS_TEST_HIDDEN_KEY__", PrimitiveType.BIGINT);
        hiddenKey.setIsKey(true);
        hiddenKey.setIsVisible(false);
        AtomicInteger uniqueId = new AtomicInteger(10);
        IntSupplier uniqueIdSupplier = uniqueId::getAndIncrement;
        Method addColumnToChangelog = SchemaChangeHandler.class.getDeclaredMethod(
                "addColumnToChangelog", List.class, Column.class, ColumnPosition.class,
                java.util.Set.class, boolean.class, IntSupplier.class);
        addColumnToChangelog.setAccessible(true);
        addColumnToChangelog.invoke(schemaChangeHandler, changelogSchema, hiddenKey, null,
                Sets.newHashSet(hiddenKey.getName()), false, uniqueIdSupplier);

        List<String> columnNames = changelogSchema.stream().map(Column::getName).collect(Collectors.toList());
        Assertions.assertEquals(1, columnNames.indexOf("__DORIS_TEST_HIDDEN_KEY__"));
        Assertions.assertEquals(2, columnNames.indexOf(Column.CHANGELOG_TSO_COL));
        Assertions.assertEquals(3, columnNames.indexOf(Column.CHANGELOG_LSN_COL));

        Column hiddenValue = new Column("__DORIS_TEST_HIDDEN_VALUE__", PrimitiveType.INT);
        hiddenValue.setIsKey(false);
        hiddenValue.setIsVisible(false);
        addColumnToChangelog.invoke(schemaChangeHandler, changelogSchema, hiddenValue, null,
                Sets.newHashSet(hiddenValue.getName()), false, uniqueIdSupplier);
        columnNames = changelogSchema.stream().map(Column::getName).collect(Collectors.toList());
        Assertions.assertFalse(columnNames.contains("__DORIS_TEST_HIDDEN_VALUE__"));
    }

    @Test
    public void testAggAddOrDropInvertedIndex() throws Exception {
        LOG.info("dbName: {}", Env.getCurrentInternalCatalog().getDbNames());

        Database db = Env.getCurrentInternalCatalog().getDbOrMetaException("test");
        OlapTable tbl = (OlapTable) db.getTableOrMetaException("sc_agg", Table.TableType.OLAP);
        tbl.readLock();
        try {
            Assertions.assertNotNull(tbl);
            Assertions.assertEquals("Doris", tbl.getEngine());
            Assertions.assertEquals(0, tbl.getIndexes().size());
        } finally {
            tbl.readUnlock();
        }

        // process agg add inverted index schema change
        String addInvertedIndexStmtStr =
                "alter table test.sc_agg add index idx_city(city) using inverted properties(\"parser\"=\"english\")";
        alterTable(addInvertedIndexStmtStr, connectContext);
        jobSize++;
        // check alter job
        Map<Long, AlterJobV2> alterJobs = Env.getCurrentEnv().getSchemaChangeHandler().getAlterJobsV2();
        LOG.info("alterJobs:{}", alterJobs);
        Assertions.assertEquals(jobSize, alterJobs.size());
        waitAlterJobDone(alterJobs);

        tbl.readLock();
        try {
            Assertions.assertEquals(1, tbl.getIndexes().size());
            String baseIndexName = tbl.getIndexNameById(tbl.getBaseIndexId());
            Assertions.assertEquals(baseIndexName, tbl.getName());
            MaterializedIndexMeta indexMeta = tbl.getIndexMetaByIndexId(tbl.getBaseIndexId());
            Assertions.assertNotNull(indexMeta);
        } finally {
            tbl.readUnlock();
        }

        // process agg drop inverted index schema change
        String dropInvertedIndexStmtStr = "alter table test.sc_agg drop index idx_city";
        alterTable(dropInvertedIndexStmtStr, connectContext);
        jobSize++;
        // check alter job
        LOG.info("alterJobs:{}", alterJobs);
        Assertions.assertEquals(jobSize, alterJobs.size());
        waitAlterJobDone(alterJobs);

        tbl.readLock();
        try {
            Assertions.assertEquals(0, tbl.getIndexes().size());
            String baseIndexName = tbl.getIndexNameById(tbl.getBaseIndexId());
            Assertions.assertEquals(baseIndexName, tbl.getName());
            MaterializedIndexMeta indexMeta = tbl.getIndexMetaByIndexId(tbl.getBaseIndexId());
            Assertions.assertNotNull(indexMeta);
        } finally {
            tbl.readUnlock();
        }
    }

    @Test
    public void testUniqAddOrDropInvertedIndex() throws Exception {

        LOG.info("dbName: {}", Env.getCurrentInternalCatalog().getDbNames());

        Database db = Env.getCurrentInternalCatalog().getDbOrMetaException("test");
        OlapTable tbl = (OlapTable) db.getTableOrMetaException("sc_uniq", Table.TableType.OLAP);
        tbl.readLock();
        try {
            Assertions.assertNotNull(tbl);
            Assertions.assertEquals("Doris", tbl.getEngine());
            Assertions.assertEquals(0, tbl.getIndexes().size());
        } finally {
            tbl.readUnlock();
        }

        // process uniq add inverted index schema change
        String addInvertedIndexStmtStr =
                "alter table test.sc_uniq add index idx_city(city) using inverted properties(\"parser\"=\"english\")";
        alterTable(addInvertedIndexStmtStr, connectContext);
        jobSize++;
        // check alter job
        Map<Long, AlterJobV2> alterJobs = Env.getCurrentEnv().getSchemaChangeHandler().getAlterJobsV2();
        LOG.info("alterJobs:{}", alterJobs);
        Assertions.assertEquals(jobSize, alterJobs.size());
        waitAlterJobDone(alterJobs);

        tbl.readLock();
        try {
            Assertions.assertEquals(1, tbl.getIndexes().size());
            String baseIndexName = tbl.getIndexNameById(tbl.getBaseIndexId());
            Assertions.assertEquals(baseIndexName, tbl.getName());
            MaterializedIndexMeta indexMeta = tbl.getIndexMetaByIndexId(tbl.getBaseIndexId());
            Assertions.assertNotNull(indexMeta);
        } finally {
            tbl.readUnlock();
        }

        // process uniq drop inverted indexn schema change
        String dropInvertedIndexStmtStr = "alter table test.sc_uniq drop index idx_city";
        alterTable(dropInvertedIndexStmtStr, connectContext);
        jobSize++;
        // check alter job
        Assertions.assertEquals(jobSize, alterJobs.size());
        waitAlterJobDone(alterJobs);

        tbl.readLock();
        try {
            Assertions.assertEquals(0, tbl.getIndexes().size());
            String baseIndexName = tbl.getIndexNameById(tbl.getBaseIndexId());
            Assertions.assertEquals(baseIndexName, tbl.getName());
            MaterializedIndexMeta indexMeta = tbl.getIndexMetaByIndexId(tbl.getBaseIndexId());
            Assertions.assertNotNull(indexMeta);
        } finally {
            tbl.readUnlock();
        }
    }

    @Test
    public void testDupAddOrDropInvertedIndex() throws Exception {

        LOG.info("dbName: {}", Env.getCurrentInternalCatalog().getDbNames());

        Database db = Env.getCurrentInternalCatalog().getDbOrMetaException("test");
        OlapTable tbl = (OlapTable) db.getTableOrMetaException("sc_dup", Table.TableType.OLAP);
        tbl.readLock();
        try {
            Assertions.assertNotNull(tbl);
            Assertions.assertEquals("Doris", tbl.getEngine());
            Assertions.assertEquals(0, tbl.getIndexes().size());
        } finally {
            tbl.readUnlock();
        }

        // process dup add inverted index schema change
        String addInvertedIndexStmtStr =
                "alter table test.sc_dup add index idx_error_msg(error_msg) using inverted properties(\"parser\"=\"standard\")";
        alterTable(addInvertedIndexStmtStr, connectContext);
        jobSize++;
        // check dup job
        Map<Long, AlterJobV2> alterJobs = Env.getCurrentEnv().getSchemaChangeHandler().getAlterJobsV2();
        LOG.info("alterJobs:{}", alterJobs);
        Assertions.assertEquals(jobSize, alterJobs.size());
        waitAlterJobDone(alterJobs);

        tbl.readLock();
        try {
            Assertions.assertEquals(1, tbl.getIndexes().size());
            String baseIndexName = tbl.getIndexNameById(tbl.getBaseIndexId());
            Assertions.assertEquals(baseIndexName, tbl.getName());
            MaterializedIndexMeta indexMeta = tbl.getIndexMetaByIndexId(tbl.getBaseIndexId());
            Assertions.assertNotNull(indexMeta);
        } finally {
            tbl.readUnlock();
        }

        // process dup drop inverted index schema change
        String dropInvertedIndexStmtStr = "alter table test.sc_dup drop index idx_error_msg";
        alterTable(dropInvertedIndexStmtStr, connectContext);
        jobSize++;
        // check alter job
        Assertions.assertEquals(jobSize, alterJobs.size());
        waitAlterJobDone(alterJobs);

        tbl.readLock();
        try {
            Assertions.assertEquals(0, tbl.getIndexes().size());
            String baseIndexName = tbl.getIndexNameById(tbl.getBaseIndexId());
            Assertions.assertEquals(baseIndexName, tbl.getName());
            MaterializedIndexMeta indexMeta = tbl.getIndexMetaByIndexId(tbl.getBaseIndexId());
            Assertions.assertNotNull(indexMeta);
        } finally {
            tbl.readUnlock();
        }
    }

    @Test
    public void testAddDuplicateInvertedIndexException() throws Exception {

        LOG.info("dbName: {}", Env.getCurrentInternalCatalog().getDbNames());

        Database db = Env.getCurrentInternalCatalog().getDbOrMetaException("test");
        OlapTable tbl = (OlapTable) db.getTableOrMetaException("sc_dup", Table.TableType.OLAP);
        tbl.readLock();
        try {
            Assertions.assertNotNull(tbl);
            Assertions.assertEquals("Doris", tbl.getEngine());
            Assertions.assertEquals(0, tbl.getIndexes().size());
        } finally {
            tbl.readUnlock();
        }

        String addInvertedIndexStmtStr = "alter table test.sc_dup add index idx_error_msg(error_msg), "
                + "add index idx_error_msg1(error_msg)";
        try {
            alterTable(addInvertedIndexStmtStr, connectContext);
        } catch (Exception e) {
            // Verify the error message contains relevant info
            Assertions.assertTrue(e.getMessage().contains("INVERTED index for column (error_msg) "
                    + "with the same analyzer selector already exists"));
        }
        addInvertedIndexStmtStr = "alter table test.sc_dup add index idx_error_msg(error_msg), "
                + "add index idx_error_msg(error_msg)";
        try {
            alterTable(addInvertedIndexStmtStr, connectContext);
        } catch (Exception e) {
            // Verify the error message contains relevant info
            Assertions.assertTrue(e.getMessage().contains("index `idx_error_msg` already exist."));
        }
    }

    @Test
    public void testDropIndexRejectedByIndexChangeJobKeepsMetadata() throws Exception {
        String tableName = "sc_drop_index_conflict";
        dropTable("test." + tableName, false);
        createTable("CREATE TABLE test." + tableName + " (\n"
                + "k1 INT,\n"
                + "v1 STRING,\n"
                + "v2 STRING,\n"
                + "INDEX idx_v1 (v1) USING INVERTED\n"
                + ") ENGINE=OLAP\n"
                + "DUPLICATE KEY(k1)\n"
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                + "PROPERTIES ('replication_num' = '1', 'light_schema_change' = 'true', "
                + "'bloom_filter_columns' = 'v2');");

        Database db = Env.getCurrentInternalCatalog().getDbOrMetaException("test");
        OlapTable tbl = (OlapTable) db.getTableOrMetaException(tableName, Table.TableType.OLAP);
        SchemaChangeHandler handler = Env.getCurrentEnv().getSchemaChangeHandler();
        Index index = tbl.getIndexes().stream()
                .filter(idx -> idx.getIndexName().equals("idx_v1"))
                .findFirst().get();
        int schemaVersion = tbl.getIndexMetaByIndexId(tbl.getBaseIndexId()).getSchemaVersion();

        // An unfinished drop job on the same index, e.g. left by DROP INDEX ... PARTITION.
        // It is only registered in indexChangeJobs so that the job scheduler does not run or cancel it.
        long jobId = Env.getCurrentEnv().getNextId();
        IndexChangeJob job = new IndexChangeJob(jobId, db.getId(), tbl.getId(), tbl.getName(), 1000L, 0,
                Lists.newArrayList(), Lists.newArrayList());
        job.setOriginIndexId(tbl.getBaseIndexId());
        String partitionName = tbl.getPartitionNames().iterator().next();
        job.setPartitionId(tbl.getPartition(partitionName).getId());
        job.setPartitionName(partitionName);
        job.setAlterInvertedIndexInfo(true, Lists.newArrayList(index));
        handler.getIndexChangeJobs().put(jobId, job);
        try {
            String dropIndexStmt = "ALTER TABLE test." + tableName + " DROP INDEX idx_v1";
            Exception e = Assertions.assertThrows(Exception.class, () -> alterTable(dropIndexStmt, connectContext));
            Assertions.assertTrue(e.getMessage().contains("has an unfinished index change job"), e.getMessage());
            Assertions.assertTrue(tbl.getIndexes().stream().anyMatch(idx -> idx.getIndexName().equals("idx_v1")));
            Assertions.assertEquals(schemaVersion, tbl.getIndexMetaByIndexId(tbl.getBaseIndexId()).getSchemaVersion());

            // The check must run before DROP COLUMN updates the bloom filter columns in place.
            String dropColumnAndIndexStmt = "ALTER TABLE test." + tableName + " DROP COLUMN v2, DROP INDEX idx_v1";
            e = Assertions.assertThrows(Exception.class, () -> alterTable(dropColumnAndIndexStmt, connectContext));
            Assertions.assertTrue(e.getMessage().contains("has an unfinished index change job"), e.getMessage());
            Assertions.assertEquals(Sets.newHashSet("v2"), tbl.getCopiedBfColumns());
            Assertions.assertNotNull(tbl.getColumn("v2"));

            job.setJobState(IndexChangeJob.JobState.FINISHED);
            alterTable(dropIndexStmt, connectContext);
            jobSize++;
            Assertions.assertTrue(tbl.getIndexes().stream().noneMatch(idx -> idx.getIndexName().equals("idx_v1")));
        } finally {
            handler.getIndexChangeJobs().remove(jobId);
        }
    }

    @Test
    public void testLightAddAndDropIndexInOneStatementRejected() throws Exception {
        String tableName = "sc_light_add_and_drop_index";
        dropTable("test." + tableName, false);
        createTable("CREATE TABLE test." + tableName + " (\n"
                + "k1 INT,\n"
                + "v1 STRING,\n"
                + "v2 STRING,\n"
                + "INDEX idx_v1 (v1) USING INVERTED\n"
                + ") ENGINE=OLAP\n"
                + "DUPLICATE KEY(k1)\n"
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                + "PROPERTIES ('replication_num' = '1', 'light_schema_change' = 'true');");

        Database db = Env.getCurrentInternalCatalog().getDbOrMetaException("test");
        OlapTable tbl = (OlapTable) db.getTableOrMetaException(tableName, Table.TableType.OLAP);
        SchemaChangeHandler handler = Env.getCurrentEnv().getSchemaChangeHandler();
        int schemaVersion = tbl.getIndexMetaByIndexId(tbl.getBaseIndexId()).getSchemaVersion();
        int indexChangeJobCount = handler.getIndexChangeJobs().size();

        // Both clauses take the light index change path, whose delete jobs carry a single direction.
        for (String clauses : Lists.newArrayList(
                "DROP INDEX idx_v1, ADD INDEX idx_v2 (v2) USING INVERTED",
                "ADD INDEX idx_v2 (v2) USING INVERTED, DROP INDEX idx_v1")) {
            String sql = "ALTER TABLE test." + tableName + " " + clauses;
            Exception e = Assertions.assertThrows(Exception.class, () -> alterTable(sql, connectContext));
            Assertions.assertTrue(e.getMessage().contains("Can not add and drop indexes in one ALTER statement"),
                    e.getMessage());
        }
        Assertions.assertEquals(Lists.newArrayList("idx_v1"),
                tbl.getIndexes().stream().map(Index::getIndexName).collect(Collectors.toList()));
        Assertions.assertEquals(schemaVersion, tbl.getIndexMetaByIndexId(tbl.getBaseIndexId()).getSchemaVersion());
        Assertions.assertEquals(indexChangeJobCount, handler.getIndexChangeJobs().size());
    }

    @Test
    public void testDropIndexRejectedByPendingBuildOfSameIndex() throws Exception {
        String tableName = "sc_drop_index_pending_build";
        dropTable("test." + tableName, false);
        createTable("CREATE TABLE test." + tableName + " (\n"
                + "k1 INT,\n"
                + "v1 STRING,\n"
                + "INDEX idx_v1 (v1) USING INVERTED\n"
                + ") ENGINE=OLAP\n"
                + "DUPLICATE KEY(k1)\n"
                + "PARTITION BY RANGE(k1) (PARTITION p1 VALUES LESS THAN (\"10\"),"
                + " PARTITION p2 VALUES LESS THAN (\"20\"))\n"
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                + "PROPERTIES ('replication_num' = '1', 'light_schema_change' = 'true');");

        Database db = Env.getCurrentInternalCatalog().getDbOrMetaException("test");
        OlapTable tbl = (OlapTable) db.getTableOrMetaException(tableName, Table.TableType.OLAP);
        SchemaChangeHandler handler = Env.getCurrentEnv().getSchemaChangeHandler();
        Index index = tbl.getIndexes().stream()
                .filter(idx -> idx.getIndexName().equals("idx_v1"))
                .findFirst().get();

        // An unfinished BUILD INDEX idx_v1 on p1. Build and drop jobs of one index are not ordered, so a
        // build running after the drop would add the dropped index back to the rowsets.
        // It is only registered in indexChangeJobs so that the job scheduler does not run or cancel it.
        long jobId = Env.getCurrentEnv().getNextId();
        IndexChangeJob job = new IndexChangeJob(jobId, db.getId(), tbl.getId(), tbl.getName(), 1000L, 0,
                Lists.newArrayList(), Lists.newArrayList());
        job.setOriginIndexId(tbl.getBaseIndexId());
        job.setPartitionId(tbl.getPartition("p1").getId());
        job.setPartitionName("p1");
        job.setAlterInvertedIndexInfo(false, Lists.newArrayList(index));
        handler.getIndexChangeJobs().put(jobId, job);
        try {
            String[][] clauseAndError = {
                    {"DROP INDEX idx_v1", "has an unfinished index change job"},
                    {"DROP INDEX idx_v1 PARTITION (p1)", "has been built specified index"}};
            for (String[] ce : clauseAndError) {
                String sql = "ALTER TABLE test." + tableName + " " + ce[0];
                Exception e = Assertions.assertThrows(Exception.class, () -> alterTable(sql, connectContext));
                Assertions.assertTrue(e.getMessage().contains(ce[1]), e.getMessage());
            }
            Assertions.assertTrue(tbl.getIndexes().stream().anyMatch(idx -> idx.getIndexName().equals("idx_v1")));

            job.setJobState(IndexChangeJob.JobState.FINISHED);
            alterTable("ALTER TABLE test." + tableName + " DROP INDEX idx_v1", connectContext);
            jobSize++;
            Assertions.assertTrue(tbl.getIndexes().stream().noneMatch(idx -> idx.getIndexName().equals("idx_v1")));
        } finally {
            handler.getIndexChangeJobs().remove(jobId);
        }
    }

    @Test
    public void testIndexChangeConflictFollowsRenamedPartition() throws Exception {
        String tableName = "sc_index_change_renamed_partition";
        dropTable("test." + tableName, false);
        createTable("CREATE TABLE test." + tableName + " (\n"
                + "k1 INT,\n"
                + "v1 STRING,\n"
                + "INDEX idx_v1 (v1) USING INVERTED\n"
                + ") ENGINE=OLAP\n"
                + "DUPLICATE KEY(k1)\n"
                + "PARTITION BY RANGE(k1) (PARTITION p1 VALUES LESS THAN (\"10\"),"
                + " PARTITION p2 VALUES LESS THAN (\"20\"))\n"
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                + "PROPERTIES ('replication_num' = '1', 'light_schema_change' = 'true');");

        Database db = Env.getCurrentInternalCatalog().getDbOrMetaException("test");
        OlapTable tbl = (OlapTable) db.getTableOrMetaException(tableName, Table.TableType.OLAP);
        SchemaChangeHandler handler = Env.getCurrentEnv().getSchemaChangeHandler();
        Index index = tbl.getIndexes().stream()
                .filter(idx -> idx.getIndexName().equals("idx_v1"))
                .findFirst().get();

        // An unfinished BUILD INDEX idx_v1 on p1 keeps the partition name it was created with.
        long jobId = Env.getCurrentEnv().getNextId();
        IndexChangeJob job = new IndexChangeJob(jobId, db.getId(), tbl.getId(), tbl.getName(), 1000L, 0,
                Lists.newArrayList(), Lists.newArrayList());
        job.setOriginIndexId(tbl.getBaseIndexId());
        job.setPartitionId(tbl.getPartition("p1").getId());
        job.setPartitionName("p1");
        job.setAlterInvertedIndexInfo(false, Lists.newArrayList(index));
        handler.getIndexChangeJobs().put(jobId, job);
        try {
            alterTable("ALTER TABLE test." + tableName + " RENAME PARTITION p1 p1_renamed", connectContext);
            String[][] clauseAndError = {
                    {"DROP INDEX idx_v1 PARTITION (p1_renamed)", "has been built specified index"},
                    {"DROP INDEX idx_v1", "has an unfinished index change job"}};
            for (String[] ce : clauseAndError) {
                String sql = "ALTER TABLE test." + tableName + " " + ce[0];
                Exception e = Assertions.assertThrows(Exception.class, () -> alterTable(sql, connectContext));
                Assertions.assertTrue(e.getMessage().contains(ce[1]), e.getMessage());
                Assertions.assertTrue(e.getMessage().contains("p1_renamed"), e.getMessage());
            }
            Assertions.assertTrue(tbl.getIndexes().stream().anyMatch(idx -> idx.getIndexName().equals("idx_v1")));
        } finally {
            handler.getIndexChangeJobs().remove(jobId);
        }
    }

    @Test
    public void testDropIndexOnPartitionsMustBeTheOnlyClause() throws Exception {
        String tableName = "sc_drop_index_on_partitions_alone";
        dropTable("test." + tableName, false);
        createTable("CREATE TABLE test." + tableName + " (\n"
                + "k1 INT,\n"
                + "vi INT,\n"
                + "v1 STRING,\n"
                + "v2 STRING,\n"
                + "INDEX idx_v1 (v1) USING INVERTED,\n"
                + "INDEX idx_v2 (v2) USING INVERTED\n"
                + ") ENGINE=OLAP\n"
                + "DUPLICATE KEY(k1)\n"
                + "PARTITION BY RANGE(k1) (PARTITION p1 VALUES LESS THAN (\"10\"),"
                + " PARTITION p2 VALUES LESS THAN (\"20\"))\n"
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                + "PROPERTIES ('replication_num' = '1', 'light_schema_change' = 'true');");

        Database db = Env.getCurrentInternalCatalog().getDbOrMetaException("test");
        OlapTable tbl = (OlapTable) db.getTableOrMetaException(tableName, Table.TableType.OLAP);
        SchemaChangeHandler handler = Env.getCurrentEnv().getSchemaChangeHandler();
        int schemaVersion = tbl.getIndexMetaByIndexId(tbl.getBaseIndexId()).getSchemaVersion();
        int indexChangeJobCount = handler.getIndexChangeJobs().size();

        // The partition scoped index job path would drop the column change and the added column, the light
        // index path would apply idx_v1 to every partition, and partition scoped drops would merge partitions.
        for (String clauses : Lists.newArrayList(
                "MODIFY COLUMN vi BIGINT NULL, DROP INDEX idx_v1 PARTITION (p1)",
                "ADD COLUMN x INT, DROP INDEX idx_v1 PARTITION (p1)",
                "DROP INDEX idx_v1 PARTITION (p1), DROP INDEX idx_v2",
                "DROP INDEX idx_v1 PARTITION (p1), DROP INDEX idx_v2 PARTITION (p2)")) {
            String sql = "ALTER TABLE test." + tableName + " " + clauses;
            Exception e = Assertions.assertThrows(Exception.class, () -> alterTable(sql, connectContext));
            Assertions.assertTrue(e.getMessage().contains("DROP INDEX on partitions can not be combined"),
                    e.getMessage());
        }
        Assertions.assertEquals(PrimitiveType.INT, tbl.getColumn("vi").getType().getPrimitiveType());
        Assertions.assertNull(tbl.getColumn("x"));
        Assertions.assertEquals(Lists.newArrayList("idx_v1", "idx_v2"),
                tbl.getIndexes().stream().map(Index::getIndexName).collect(Collectors.toList()));
        Assertions.assertEquals(schemaVersion, tbl.getIndexMetaByIndexId(tbl.getBaseIndexId()).getSchemaVersion());
        Assertions.assertEquals(indexChangeJobCount, handler.getIndexChangeJobs().size());

        // Alone, it still submits an index job for the partition and keeps the index in the table metadata.
        alterTable("ALTER TABLE test." + tableName + " DROP INDEX idx_v1 PARTITION (p1)", connectContext);
        Assertions.assertEquals(indexChangeJobCount + 1, handler.getIndexChangeJobs().size());
        Assertions.assertEquals(Lists.newArrayList("idx_v1", "idx_v2"),
                tbl.getIndexes().stream().map(Index::getIndexName).collect(Collectors.toList()));
    }

    private enum AddIndexPath { LIGHT, LIGHT_AND_BUILD, HEAVY }

    private OlapTable createBuildModeTable(String tableName) throws Exception {
        dropTable("test." + tableName, false);
        createTable("CREATE TABLE test." + tableName + " (\n"
                + "k1 INT,\n"
                + "v1 STRING,\n"
                + "v2 STRING,\n"
                + "v3 STRING\n"
                + ") ENGINE=OLAP\n"
                + "DUPLICATE KEY(k1)\n"
                + "PARTITION BY RANGE(k1) (PARTITION p1 VALUES LESS THAN (\"10\"),"
                + " PARTITION p2 VALUES LESS THAN (\"20\"))\n"
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                + "PROPERTIES ('replication_num' = '1', 'light_schema_change' = 'true');");
        Database db = Env.getCurrentInternalCatalog().getDbOrMetaException("test");
        return (OlapTable) db.getTableOrMetaException(tableName, Table.TableType.OLAP);
    }

    // Runs one ALTER that adds the given indexes and checks how it ran: a light change publishes the indexes
    // at once, a light change with build also submits one build job per partition for indexesToBuild, and a
    // heavy change runs a schema change job that rewrites the existing data.
    private void assertAddIndexRuns(OlapTable tbl, String sql, AddIndexPath path, List<String> addedIndexes,
            List<String> indexesToBuild) throws Exception {
        SchemaChangeHandler handler = Env.getCurrentEnv().getSchemaChangeHandler();
        Set<Long> alterJobIdsBefore = Sets.newHashSet(handler.getAlterJobsV2().keySet());
        Set<Long> indexJobIdsBefore = Sets.newHashSet(handler.getIndexChangeJobs().keySet());

        alterTable(sql, connectContext);
        jobSize++;

        List<AlterJobV2> newJobs = handler.getAlterJobsV2().values().stream()
                .filter(job -> job.getTableId() == tbl.getId() && !alterJobIdsBefore.contains(job.getJobId()))
                .collect(Collectors.toList());
        List<IndexChangeJob> newIndexJobs = handler.getIndexChangeJobs().values().stream()
                .filter(job -> !indexJobIdsBefore.contains(job.getJobId()))
                .collect(Collectors.toList());
        Assertions.assertEquals(1, newJobs.size(), sql);
        if (path == AddIndexPath.HEAVY) {
            Assertions.assertEquals(OlapTable.OlapTableState.SCHEMA_CHANGE, tbl.getState(), sql);
            Assertions.assertTrue(newIndexJobs.isEmpty(), sql);
            waitAlterJobDone(handler.getAlterJobsV2());
        } else {
            Assertions.assertEquals(OlapTable.OlapTableState.NORMAL, tbl.getState(), sql);
            Assertions.assertEquals(AlterJobV2.JobState.FINISHED, newJobs.get(0).getJobState(), sql);
        }
        for (String indexName : addedIndexes) {
            Assertions.assertTrue(tbl.getIndexes().stream().anyMatch(idx -> idx.getIndexName().equals(indexName)),
                    sql + " should add " + indexName);
        }
        if (path == AddIndexPath.LIGHT) {
            Assertions.assertTrue(newIndexJobs.isEmpty(), sql);
        }
        if (path == AddIndexPath.LIGHT_AND_BUILD) {
            List<Index> built = tbl.getIndexes().stream()
                    .filter(idx -> indexesToBuild.contains(idx.getIndexName())).collect(Collectors.toList());
            List<Index> notBuilt = tbl.getIndexes().stream()
                    .filter(idx -> !indexesToBuild.contains(idx.getIndexName())).collect(Collectors.toList());
            Assertions.assertEquals(indexesToBuild.size(), built.size(), sql);
            Assertions.assertEquals(Sets.newHashSet(tbl.getPartitionNames()), newIndexJobs.stream()
                    .map(IndexChangeJob::getPartitionName).collect(Collectors.toSet()), sql);
            Assertions.assertEquals(tbl.getPartitionNames().size(), newIndexJobs.size(), sql);
            // Images do not hold build jobs, so every partition stays pending until its build job ends.
            for (Index index : built) {
                Assertions.assertEquals(Sets.newHashSet(tbl.getPartitionIds()),
                        tbl.getPendingIndexBuilds().get(index.getIndexId()), sql);
            }
            for (IndexChangeJob job : newIndexJobs) {
                Assertions.assertEquals(tbl.getId(), job.getTableId());
                Assertions.assertTrue(job.getAlterInvertedIndexesInfo().startsWith("[ADD "), sql);
                for (Index index : built) {
                    Assertions.assertTrue(job.hasAlterInvertedIndex(Lists.newArrayList(index)), sql);
                }
                Assertions.assertFalse(job.hasAlterInvertedIndex(notBuilt), sql);
            }
        }
    }

    @Test
    public void testAddIndexBuildDeferred() throws Exception {
        OlapTable tbl = createBuildModeTable("sc_build_deferred");
        String alter = "ALTER TABLE test.sc_build_deferred ";
        boolean enableAddIndexForNewData = connectContext.getSessionVariable().isEnableAddIndexForNewData();
        connectContext.getSessionVariable().setEnableAddIndexForNewData(false);
        try {
            // BUILD DEFERRED only changes metadata, whatever the session variable says.
            assertAddIndexRuns(tbl, alter + "ADD INDEX idx_v1 (v1) USING INVERTED PROPERTIES ('parser' = 'english')"
                    + " BUILD DEFERRED", AddIndexPath.LIGHT, Lists.newArrayList("idx_v1"), Lists.newArrayList());
            assertAddIndexRuns(tbl, alter + "ADD INDEX ngram_v2 (v2) USING NGRAM_BF"
                    + " PROPERTIES ('gram_size' = '3', 'bf_size' = '256') BUILD DEFERRED",
                    AddIndexPath.LIGHT, Lists.newArrayList("ngram_v2"), Lists.newArrayList());
            assertAddIndexRuns(tbl, "CREATE INDEX bf_v3 ON test.sc_build_deferred (v3) USING BLOOMFILTER"
                    + " BUILD DEFERRED", AddIndexPath.LIGHT, Lists.newArrayList("bf_v3"), Lists.newArrayList());
        } finally {
            connectContext.getSessionVariable().setEnableAddIndexForNewData(enableAddIndexForNewData);
        }
    }

    @Test
    public void testAddIndexBuildDeferredRejected() throws Exception {
        OlapTable tbl = createBuildModeTable("sc_build_deferred_rejected");
        String alter = "ALTER TABLE test.sc_build_deferred_rejected ";
        int schemaVersion = tbl.getIndexMetaByIndexId(tbl.getBaseIndexId()).getSchemaVersion();
        boolean enableAddIndexForNewData = connectContext.getSessionVariable().isEnableAddIndexForNewData();
        connectContext.getSessionVariable().setEnableAddIndexForNewData(false);
        try {
            // A deferred index can not ride on a statement that rewrites or changes the existing data.
            for (String clauses : Lists.newArrayList(
                    "ADD COLUMN x INT, ADD INDEX idx_v1 (v1) USING INVERTED BUILD DEFERRED",
                    "ADD INDEX idx_v1 (v1) USING INVERTED BUILD DEFERRED,"
                            + " ADD INDEX ngram_v2 (v2) USING NGRAM_BF PROPERTIES ('gram_size' = '3', 'bf_size' = '256')",
                    "ADD INDEX idx_v1 (v1) USING INVERTED BUILD DEFERRED,"
                            + " ADD INDEX bf_v2 (v2) USING BLOOMFILTER BUILD IMMEDIATE")) {
                Exception e = Assertions.assertThrows(Exception.class,
                        () -> alterTable(alter + clauses, connectContext), clauses);
                Assertions.assertTrue(e.getMessage().contains("BUILD DEFERRED can not be combined"), e.getMessage());
            }
        } finally {
            connectContext.getSessionVariable().setEnableAddIndexForNewData(enableAddIndexForNewData);
        }

        boolean enableLightIndexChange = Config.enable_light_index_change;
        Config.enable_light_index_change = false;
        try {
            Exception e = Assertions.assertThrows(Exception.class, () -> alterTable(
                    alter + "ADD INDEX idx_v1 (v1) USING INVERTED BUILD DEFERRED", connectContext));
            Assertions.assertTrue(e.getMessage().contains("BUILD DEFERRED requires enable_light_index_change=true"),
                    e.getMessage());
        } finally {
            Config.enable_light_index_change = enableLightIndexChange;
        }

        Assertions.assertNull(tbl.getColumn("x"));
        Assertions.assertTrue(tbl.getIndexes().isEmpty());
        Assertions.assertEquals(schemaVersion, tbl.getIndexMetaByIndexId(tbl.getBaseIndexId()).getSchemaVersion());
    }

    @Test
    public void testBuildImmediateJobsRecoveredAfterFailover() throws Exception {
        OlapTable tbl = createBuildModeTable("sc_build_immediate_failover");
        Database db = Env.getCurrentInternalCatalog().getDbOrMetaException("test");
        SchemaChangeHandler handler = Env.getCurrentEnv().getSchemaChangeHandler();
        Set<Long> jobIdsBefore = Sets.newHashSet(handler.getIndexChangeJobs().keySet());

        Index index = replayBuildImmediateAddIndex(db, tbl);
        Assertions.assertTrue(tbl.getIndexes().stream().anyMatch(idx -> idx.getIndexId() == index.getIndexId()));

        // Only the build job of p1 was journaled before the old master stopped.
        IndexChangeJob p1Job = new IndexChangeJob(Env.getCurrentEnv().getNextId(), db.getId(), tbl.getId(),
                tbl.getName(), 1000L, 0, Lists.newArrayList(), Lists.newArrayList());
        p1Job.setOriginIndexId(tbl.getBaseIndexId());
        p1Job.setPartitionId(tbl.getPartition("p1").getId());
        p1Job.setPartitionName("p1");
        p1Job.setAlterInvertedIndexInfo(false, Lists.newArrayList(index));
        handler.replayIndexChangeJob(p1Job);

        // Only the missing p2 job is cancelled. The journaled p1 job can still run.
        handler.cancelMissingIndexBuilds();
        handler.cancelMissingIndexBuilds();
        List<IndexChangeJob> newJobs = handler.getIndexChangeJobs().values().stream()
                .filter(job -> !jobIdsBefore.contains(job.getJobId()) && job.getTableId() == tbl.getId())
                .collect(Collectors.toList());
        Assertions.assertEquals(Lists.newArrayList("p1", "p2"), newJobs.stream()
                .map(IndexChangeJob::getPartitionName).sorted().collect(Collectors.toList()));
        for (IndexChangeJob job : newJobs) {
            Assertions.assertTrue(job.hasAlterInvertedIndex(Lists.newArrayList(index)));
            Assertions.assertTrue(job.getAlterInvertedIndexesInfo().startsWith("[ADD "));
        }
        IndexChangeJob p2Job = newJobs.stream().filter(job -> job.getPartitionName().equals("p2"))
                .findFirst().orElseThrow();
        Assertions.assertEquals(IndexChangeJob.JobState.CANCELLED, p2Job.getJobState());
        Assertions.assertFalse(handler.runnableIndexChangeJob.containsKey(p2Job.getJobId()));
        Assertions.assertSame(p1Job, handler.runnableIndexChangeJob.get(p1Job.getJobId()));
        Assertions.assertEquals(Sets.newHashSet(p1Job.getPartitionId()),
                tbl.getPendingIndexBuilds().get(index.getIndexId()));

        String sql = "SHOW BUILD INDEX FROM test WHERE TableName = 'sc_build_immediate_failover'"
                + " AND State = 'CANCELLED'";
        ShowBuildIndexCommand show = (ShowBuildIndexCommand) new NereidsParser().parseSingle(sql);
        List<List<String>> rows = show.doRun(connectContext, new StmtExecutor(connectContext, sql)).getResultRows();
        Assertions.assertEquals(1, rows.size());
        Assertions.assertEquals(String.valueOf(p2Job.getJobId()), rows.get(0).get(0));
        Assertions.assertEquals("p2", rows.get(0).get(2));
        Assertions.assertTrue(rows.get(0).get(3).contains("idx_v1"));
        Assertions.assertEquals("CANCELLED", rows.get(0).get(7));
        Assertions.assertTrue(rows.get(0).get(8).contains("master"));
        Assertions.assertTrue(rows.get(0).get(8).contains("BUILD INDEX"));

        runCommand("BUILD INDEX idx_v1 ON test.sc_build_immediate_failover PARTITION (p2)");
        List<IndexChangeJob> retries = handler.runnableIndexChangeJob.values().stream()
                .filter(job -> job.getTableId() == tbl.getId() && job.getPartitionId() == p2Job.getPartitionId())
                .collect(Collectors.toList());
        Assertions.assertEquals(1, retries.size());
        Assertions.assertNotEquals(p2Job.getJobId(), retries.get(0).getJobId());
        Assertions.assertEquals(IndexChangeJob.JobState.CANCELLED, p2Job.getJobState());
        endBuildJobs(handler, tbl);
        Assertions.assertFalse(tbl.hasPendingIndexBuilds());
    }

    @Test
    public void testPendingIndexBuildsTrackedPerIndexAndPartition() throws Exception {
        OlapTable tbl = createBuildModeTable("sc_build_immediate_pending");
        long p1 = tbl.getPartition("p1").getId();
        long p2 = tbl.getPartition("p2").getId();
        // Index 1 still lacks the build job of p2; another BUILD IMMEDIATE adds index 2 next to it.
        tbl.addPendingIndexBuilds(Lists.newArrayList(1L), Lists.newArrayList(p2));
        tbl.addPendingIndexBuilds(Lists.newArrayList(2L), Lists.newArrayList(p1, p2));
        // A build job of index 2 on p2 covers neither index 1 there nor index 2 on p1.
        tbl.removePendingIndexBuilds(Lists.newArrayList(2L), p2);
        Map<Long, Set<Long>> expected = Maps.newHashMap();
        expected.put(1L, Sets.newHashSet(p2));
        expected.put(2L, Sets.newHashSet(p1));
        Assertions.assertEquals(expected, tbl.getPendingIndexBuilds());

        // The pending builds are table metadata, so an image keeps them.
        OlapTable restored = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(tbl), OlapTable.class);
        Assertions.assertEquals(expected, restored.getPendingIndexBuilds());

        tbl.removePendingIndexBuilds(Lists.newArrayList(1L, 2L), p2);
        tbl.removePendingIndexBuilds(Lists.newArrayList(2L), p1);
        Assertions.assertFalse(tbl.hasPendingIndexBuilds());
    }

    @Test
    public void testPendingIndexBuildsReplacedNotChangedInPlace() throws Exception {
        OlapTable tbl = createBuildModeTable("sc_build_immediate_pending_copy");
        long p1 = tbl.getPartition("p1").getId();
        long p2 = tbl.getPartition("p2").getId();
        tbl.addPendingIndexBuilds(Lists.newArrayList(1L), Lists.newArrayList(p1, p2));
        // BACKUP serializes the table under the read lock only, while a build job that ends changes the pending
        // builds without it, so a map that serialization may be reading must never change.
        Map<Long, Set<Long>> published = Deencapsulation.getField(tbl, "pendingIndexBuilds");
        tbl.removePendingIndexBuilds(Lists.newArrayList(1L), p1);
        tbl.addPendingIndexBuilds(Lists.newArrayList(2L), Lists.newArrayList(p1));
        Map<Long, Set<Long>> expected = Maps.newHashMap();
        expected.put(1L, Sets.newHashSet(p1, p2));
        Assertions.assertEquals(expected, published);

        expected.put(1L, Sets.newHashSet(p2));
        expected.put(2L, Sets.newHashSet(p1));
        Assertions.assertEquals(expected, tbl.getPendingIndexBuilds());
    }

    @Test
    public void testPendingIndexBuildsRecoveredFromImage() throws Exception {
        OlapTable tbl = createBuildModeTable("sc_build_immediate_image");
        alterTable("ALTER TABLE test.sc_build_immediate_image ADD INDEX idx_v1 (v1) USING INVERTED BUILD DEFERRED",
                connectContext);
        jobSize++;
        Index index = tbl.getIndexes().stream().filter(idx -> idx.getIndexName().equals("idx_v1")).findFirst().get();
        // An image saved after the metadata record of a BUILD IMMEDIATE ADD INDEX and before its build job records
        // holds the pending builds only in the table.
        tbl.addPendingIndexBuilds(Lists.newArrayList(index.getIndexId()), tbl.getPartitionIds());

        // An image has neither job. Report both missing partitions once without scheduling any builds.
        SchemaChangeHandler newMaster = new SchemaChangeHandler();
        newMaster.cancelMissingIndexBuilds();
        newMaster.cancelMissingIndexBuilds();
        Assertions.assertEquals(Lists.newArrayList("p1", "p2"), cancelledPartitions(newMaster, tbl, index));
        Assertions.assertFalse(tbl.hasPendingIndexBuilds());
    }

    @Test
    public void testPendingIndexBuildsKeptAcrossRenames() throws Exception {
        Database db = Env.getCurrentInternalCatalog().getDbOrMetaException("test");
        SchemaChangeHandler handler = Env.getCurrentEnv().getSchemaChangeHandler();

        // The cancellation shows the current partition name so the user can retry it.
        OlapTable partitioned = createBuildModeTable("sc_build_immediate_rename_partition");
        Index partitionedIndex = replayBuildImmediateAddIndex(db, partitioned);
        alterTable("ALTER TABLE test.sc_build_immediate_rename_partition RENAME PARTITION p1 p1_new", connectContext);
        handler.cancelMissingIndexBuilds();
        Assertions.assertEquals(Lists.newArrayList("p1_new", "p2"),
                cancelledPartitions(handler, partitioned, partitionedIndex));
        Assertions.assertFalse(partitioned.hasPendingIndexBuilds());

        // Renaming an unpartitioned table renames its only partition as well.
        dropTable("test.sc_build_immediate_rename_table", false);
        dropTable("test.sc_build_immediate_renamed_table", false);
        createTable("CREATE TABLE test.sc_build_immediate_rename_table (k1 INT, v1 STRING) ENGINE=OLAP\n"
                + "DUPLICATE KEY(k1) DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                + "PROPERTIES ('replication_num' = '1', 'light_schema_change' = 'true');");
        OlapTable unpartitioned = (OlapTable) db.getTableOrMetaException("sc_build_immediate_rename_table",
                Table.TableType.OLAP);
        Index unpartitionedIndex = replayBuildImmediateAddIndex(db, unpartitioned);
        alterTable("ALTER TABLE test.sc_build_immediate_rename_table RENAME sc_build_immediate_renamed_table",
                connectContext);
        handler.cancelMissingIndexBuilds();
        Assertions.assertEquals(Lists.newArrayList("sc_build_immediate_renamed_table"),
                cancelledPartitions(handler, unpartitioned, unpartitionedIndex));
        Assertions.assertFalse(unpartitioned.hasPendingIndexBuilds());
    }

    @Test
    public void testPendingIndexBuildsKeptAcrossDropAndRecover() throws Exception {
        Database db = Env.getCurrentInternalCatalog().getDbOrMetaException("test");
        SchemaChangeHandler handler = Env.getCurrentEnv().getSchemaChangeHandler();

        // The master runs while the table is in the recycle bin, then the table is recovered.
        OlapTable table = createBuildModeTable("sc_build_immediate_recover_table");
        Index tableIndex = replayBuildImmediateAddIndex(db, table);
        runCommand("DROP TABLE test.sc_build_immediate_recover_table");
        handler.cancelMissingIndexBuilds();
        runCommand("RECOVER TABLE test.sc_build_immediate_recover_table");
        handler.cancelMissingIndexBuilds();
        Assertions.assertEquals(Lists.newArrayList("p1", "p2"), cancelledPartitions(handler, table, tableIndex));

        // Only the live partition gets a cancellation until the other partition is recovered.
        OlapTable partitioned = createBuildModeTable("sc_build_immediate_recover_partition");
        Index partitionIndex = replayBuildImmediateAddIndex(db, partitioned);
        runCommand("ALTER TABLE test.sc_build_immediate_recover_partition DROP PARTITION p1");
        handler.cancelMissingIndexBuilds();
        Assertions.assertEquals(Lists.newArrayList("p2"), cancelledPartitions(handler, partitioned, partitionIndex));
        runCommand("RECOVER PARTITION p1 FROM test.sc_build_immediate_recover_partition");
        handler.cancelMissingIndexBuilds();
        Assertions.assertEquals(Lists.newArrayList("p1", "p2"),
                cancelledPartitions(handler, partitioned, partitionIndex));
        Assertions.assertFalse(partitioned.hasPendingIndexBuilds());

        // And for a database.
        runCommand("DROP DATABASE IF EXISTS sc_build_immediate_recover_db FORCE");
        createDatabase("sc_build_immediate_recover_db");
        createTable("CREATE TABLE sc_build_immediate_recover_db.t (k1 INT, v1 STRING) ENGINE=OLAP\n"
                + "DUPLICATE KEY(k1) DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                + "PROPERTIES ('replication_num' = '1', 'light_schema_change' = 'true');");
        Database recoverDb = Env.getCurrentInternalCatalog().getDbOrMetaException("sc_build_immediate_recover_db");
        OlapTable dbTable = (OlapTable) recoverDb.getTableOrMetaException("t", Table.TableType.OLAP);
        Index dbIndex = replayBuildImmediateAddIndex(recoverDb, dbTable);
        runCommand("DROP DATABASE sc_build_immediate_recover_db");
        handler.cancelMissingIndexBuilds();
        runCommand("RECOVER DATABASE sc_build_immediate_recover_db");
        handler.cancelMissingIndexBuilds();
        Assertions.assertEquals(Lists.newArrayList("t"), cancelledPartitions(handler, dbTable, dbIndex));
    }

    @Test
    public void testPendingIndexBuildsKeptUntilBuildJobsEnd() throws Exception {
        OlapTable tbl = createBuildModeTable("sc_build_immediate_job_end");
        Database db = Env.getCurrentInternalCatalog().getDbOrMetaException("test");
        SchemaChangeHandler handler = Env.getCurrentEnv().getSchemaChangeHandler();
        Index index = replayBuildImmediateAddIndex(db, tbl);
        long p1 = tbl.getPartition("p1").getId();
        long p2 = tbl.getPartition("p2").getId();

        // The build job of p1 is journaled and waits for earlier loads to finish.
        IndexChangeJob p1Job = new IndexChangeJob(Env.getCurrentEnv().getNextId(), db.getId(), tbl.getId(),
                tbl.getName(), 1000L, 0, Lists.newArrayList(), Lists.newArrayList());
        p1Job.setOriginIndexId(tbl.getBaseIndexId());
        p1Job.setPartitionId(p1);
        p1Job.setPartitionName("p1");
        p1Job.setAlterInvertedIndexInfo(false, Lists.newArrayList(index));
        handler.replayIndexChangeJob(p1Job);
        // Images do not hold build jobs, so the build of p1 stays pending until its job ends.
        Map<Long, Set<Long>> expected = Maps.newHashMap();
        expected.put(index.getIndexId(), Sets.newHashSet(p1, p2));
        Assertions.assertEquals(expected, tbl.getPendingIndexBuilds());

        // A finished job clears just its own partition.
        p1Job.setJobState(IndexChangeJob.JobState.FINISHED);
        handler.replayIndexChangeJob(p1Job);
        expected.put(index.getIndexId(), Sets.newHashSet(p2));
        Assertions.assertEquals(expected, tbl.getPendingIndexBuilds());

        handler.cancelMissingIndexBuilds();
        Assertions.assertFalse(tbl.hasPendingIndexBuilds());
        IndexChangeJob p2Job = handler.getIndexChangeJobs().values().stream()
                .filter(job -> job.getTableId() == tbl.getId() && job.getPartitionId() == p2).findFirst().get();
        Assertions.assertEquals(IndexChangeJob.JobState.CANCELLED, p2Job.getJobState());
        Assertions.assertTrue(p2Job.getFinishedTimeMs() > 0);

        // Another FE replays just the cancellation for p2, with no preceding job creation record.
        tbl.addPendingIndexBuilds(Lists.newArrayList(index.getIndexId()), Lists.newArrayList(p2));
        SchemaChangeHandler follower = new SchemaChangeHandler();
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            p2Job.write(out);
        }
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
            follower.replayIndexChangeJob(IndexChangeJob.read(in));
        }
        Assertions.assertFalse(tbl.hasPendingIndexBuilds());
        follower.cancelMissingIndexBuilds();
        Assertions.assertEquals(Lists.newArrayList("p2"), cancelledPartitions(follower, tbl, index));
        Assertions.assertTrue(follower.getIndexChangeJobs().containsKey(p2Job.getJobId()));
    }

    @Test
    public void testPendingIndexBuildsSkipTableDroppedBeforeLock() throws Exception {
        OlapTable tbl = createBuildModeTable("sc_build_immediate_drop_race");
        Database db = Env.getCurrentInternalCatalog().getDbOrMetaException("test");
        SchemaChangeHandler handler = Env.getCurrentEnv().getSchemaChangeHandler();
        Index index = replayBuildImmediateAddIndex(db, tbl);

        // A DROP TABLE commits after the master looked the table up and before it locks the table.
        tbl.markDropped();
        handler.cancelMissingIndexBuilds();
        Assertions.assertTrue(cancelledPartitions(handler, tbl, index).isEmpty());
        Assertions.assertTrue(tbl.hasPendingIndexBuilds());

        // RECOVER TABLE brings it back and watches it again.
        tbl.unmarkDropped();
        handler.watchPendingIndexBuilds(db.getId(), tbl);
        handler.cancelMissingIndexBuilds();
        Assertions.assertEquals(Lists.newArrayList("p1", "p2"), cancelledPartitions(handler, tbl, index));
    }

    @Test
    public void testPendingIndexBuildsWatchKeptWhenRecoveredDuringLookup() throws Exception {
        Database db = Env.getCurrentInternalCatalog().getDbOrMetaException("test");
        Alter alter = Env.getCurrentEnv().getAlterInstance();
        SchemaChangeHandler handler = (SchemaChangeHandler) alter.getSchemaChangeHandler();
        OlapTable tbl = createBuildModeTable("sc_build_immediate_recover_race");
        Index index = replayBuildImmediateAddIndex(db, tbl);
        runCommand("DROP TABLE test.sc_build_immediate_recover_race");

        // A master of its own, so the running schema change daemon does not touch its watches. It still watches the
        // dropped table, as it would after watching it before the DROP.
        SchemaChangeHandler spyHandler = Mockito.spy(new SchemaChangeHandler());
        spyHandler.watchPendingIndexBuilds(db.getId(), tbl);
        // RECOVER TABLE runs right after the master found the table missing, before it moves on.
        AtomicBoolean recovered = new AtomicBoolean(false);
        Mockito.doAnswer(invocation -> {
            Object table = invocation.callRealMethod();
            if (table == null && recovered.compareAndSet(false, true)) {
                runCommand("RECOVER TABLE test.sc_build_immediate_recover_race");
            }
            return table;
        }).when(spyHandler).lookUpWatchedTable(Mockito.any(), Mockito.eq(tbl.getId()));
        Deencapsulation.setField(alter, "schemaChangeHandler", spyHandler);
        try {
            spyHandler.cancelMissingIndexBuilds();
            Assertions.assertTrue(recovered.get());
            // The recovery's watch survives, so the next cycle reports both missing jobs.
            spyHandler.cancelMissingIndexBuilds();
            Assertions.assertEquals(Lists.newArrayList("p1", "p2"), cancelledPartitions(spyHandler, tbl, index));
        } finally {
            Deencapsulation.setField(alter, "schemaChangeHandler", handler);
        }
    }

    @Test
    public void testStoragePolicyRejectedWhilePendingIndexBuildsRemain() throws Exception {
        boolean enableStoragePolicy = Config.enable_storage_policy;
        Config.enable_storage_policy = true;
        try {
            executeSql("CREATE RESOURCE IF NOT EXISTS \"sc_build_immediate_resource\" PROPERTIES("
                    + "\"type\"=\"s3\", \"AWS_REGION\"=\"bj\", \"AWS_ENDPOINT\"=\"bj.s3.example\","
                    + "\"AWS_ROOT_PATH\"=\"path/to/root\", \"AWS_SECRET_KEY\"=\"sk\", \"AWS_ACCESS_KEY\"=\"ak\","
                    + "\"AWS_BUCKET\"=\"test-bucket\", \"s3_validity_check\"=\"false\")");
            executeSql("CREATE STORAGE POLICY IF NOT EXISTS sc_build_immediate_policy PROPERTIES("
                    + "\"storage_resource\"=\"sc_build_immediate_resource\","
                    + "\"cooldown_datetime\"=\"2999-01-01 00:00:00\")");
            OlapTable tbl = createBuildModeTable("sc_build_policy_pending");
            Database db = Env.getCurrentInternalCatalog().getDbOrMetaException("test");
            // A failover left BUILD IMMEDIATE builds that no job covers yet.
            replayBuildImmediateAddIndex(db, tbl);
            Exception e = Assertions.assertThrows(Exception.class, () -> alterTable(
                    "ALTER TABLE test.sc_build_policy_pending SET ('storage_policy' = 'sc_build_immediate_policy')",
                    connectContext));
            Assertions.assertTrue(e.getMessage().contains("while BUILD INDEX jobs on it have not finished"),
                    e.getMessage());
            Assertions.assertTrue(Strings.isNullOrEmpty(tbl.getStoragePolicy()));
        } finally {
            Config.enable_storage_policy = enableStoragePolicy;
        }
    }

    private void runCommand(String sql) throws Exception {
        LogicalPlan parsed = new NereidsParser().parseSingle(sql);
        ((Command) parsed).run(connectContext, new StmtExecutor(connectContext, sql));
    }

    // Replays the metadata record of a BUILD IMMEDIATE ADD INDEX of v1 without any build job record, as an FE that
    // becomes master does after the old master stopped between them.
    private Index replayBuildImmediateAddIndex(Database db, OlapTable tbl) throws Exception {
        Index index = new Index(Env.getCurrentEnv().getNextId(), "idx_v1", Lists.newArrayList("v1"),
                IndexType.INVERTED, Maps.newHashMap(), "");
        Map<Long, LinkedList<Column>> indexSchemaMap = Maps.newHashMap();
        indexSchemaMap.put(tbl.getBaseIndexId(), new LinkedList<>(tbl.getBaseSchema(true)));
        List<Index> indexes = Lists.newArrayList(tbl.getIndexes());
        indexes.add(index);
        Env.getCurrentEnv().getSchemaChangeHandler().replayModifyTableAddOrDropInvertedIndices(
                new TableAddOrDropInvertedIndicesInfo("", db.getId(), tbl.getId(), indexSchemaMap, indexes,
                        Lists.newArrayList(index), false, Env.getCurrentEnv().getNextId(),
                        Lists.newArrayList(index.getIndexId())));
        // Replay registers the finished light schema change job, as the light ADD INDEX did on the old master.
        jobSize++;
        Assertions.assertTrue(tbl.hasPendingIndexBuilds());
        return index;
    }

    // Ends the table's build jobs as replaying the journal record of their finish does.
    private static void endBuildJobs(SchemaChangeHandler handler, OlapTable tbl) throws Exception {
        for (IndexChangeJob job : Lists.newArrayList(handler.getIndexChangeJobs().values())) {
            if (job.getTableId() == tbl.getId() && !job.isDone()) {
                job.setJobState(IndexChangeJob.JobState.FINISHED);
                handler.replayIndexChangeJob(job);
            }
        }
    }

    private static List<String> cancelledPartitions(SchemaChangeHandler handler, OlapTable tbl, Index index) {
        List<String> partitions = Lists.newArrayList();
        for (IndexChangeJob job : handler.getIndexChangeJobs().values()) {
            if (job.getTableId() == tbl.getId() && job.hasAlterInvertedIndex(Lists.newArrayList(index))) {
                Assertions.assertEquals(IndexChangeJob.JobState.CANCELLED, job.getJobState());
                Assertions.assertFalse(handler.runnableIndexChangeJob.containsKey(job.getJobId()));
                partitions.add(job.getPartitionName());
            }
        }
        return partitions.stream().sorted().collect(Collectors.toList());
    }

    @Test
    public void testAddIndexBuildImmediateRejectsVariantColumn() throws Exception {
        dropTable("test.sc_build_immediate_variant", false);
        createTable("CREATE TABLE test.sc_build_immediate_variant (k1 INT, v VARIANT) ENGINE=OLAP\n"
                + "DUPLICATE KEY(k1) DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                + "PROPERTIES ('replication_num' = '1', 'light_schema_change' = 'true');");
        Database db = Env.getCurrentInternalCatalog().getDbOrMetaException("test");
        OlapTable tbl = (OlapTable) db.getTableOrMetaException("sc_build_immediate_variant", Table.TableType.OLAP);
        SchemaChangeHandler handler = Env.getCurrentEnv().getSchemaChangeHandler();
        int indexChangeJobCount = handler.getIndexChangeJobs().size();

        // BUILD INDEX can not build an index on a VARIANT column, so IMMEDIATE must not publish one.
        Exception e = Assertions.assertThrows(Exception.class, () -> alterTable(
                "ALTER TABLE test.sc_build_immediate_variant ADD INDEX idx_v (v) USING INVERTED"
                        + " PROPERTIES ('parser' = 'english') BUILD IMMEDIATE", connectContext));
        Assertions.assertTrue(e.getMessage().contains(
                "BUILD IMMEDIATE is not supported for index idx_v on VARIANT column v"), e.getMessage());
        Assertions.assertTrue(tbl.getIndexes().isEmpty());
        Assertions.assertEquals(indexChangeJobCount, handler.getIndexChangeJobs().size());

        // BUILD DEFERRED still adds it for new data.
        assertAddIndexRuns(tbl, "ALTER TABLE test.sc_build_immediate_variant ADD INDEX idx_v (v) USING INVERTED"
                + " PROPERTIES ('parser' = 'english') BUILD DEFERRED", AddIndexPath.LIGHT,
                Lists.newArrayList("idx_v"), Lists.newArrayList());
    }

    @Test
    public void testAddAnnIndexBuildImmediateMustRunAlone() throws Exception {
        dropTable("test.sc_build_immediate_ann", false);
        createTable("CREATE TABLE test.sc_build_immediate_ann (k1 INT, embedding ARRAY<FLOAT> NOT NULL, msg STRING)"
                + " ENGINE=OLAP\n"
                + "DUPLICATE KEY(k1) DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                + "PROPERTIES ('replication_num' = '1', 'light_schema_change' = 'true');");
        Database db = Env.getCurrentInternalCatalog().getDbOrMetaException("test");
        OlapTable tbl = (OlapTable) db.getTableOrMetaException("sc_build_immediate_ann", Table.TableType.OLAP);
        String addAnn = "ADD INDEX idx_ann (embedding) USING ANN PROPERTIES"
                + " ('index_type' = 'hnsw', 'metric_type' = 'l2_distance', 'dim' = '4') BUILD IMMEDIATE";

        // A heavy schema change may only link the existing segments, which builds no ANN index for them. Another
        // clause or another index of the statement that needs the heavy schema change both make it heavy.
        for (String other : Lists.newArrayList("ADD COLUMN x INT",
                "ADD INDEX ngram_msg (msg) USING NGRAM_BF PROPERTIES ('gram_size' = '3', 'bf_size' = '256')")) {
            Exception e = Assertions.assertThrows(Exception.class, () -> alterTable(
                    "ALTER TABLE test.sc_build_immediate_ann " + other + ", " + addAnn, connectContext), other);
            Assertions.assertTrue(e.getMessage().contains("BUILD IMMEDIATE for ANN index idx_ann"), e.getMessage());
        }
        Assertions.assertNull(tbl.getColumn("x"));
        Assertions.assertTrue(tbl.getIndexes().isEmpty());

        // Alone, it adds the index and builds the existing data with BUILD INDEX jobs.
        assertAddIndexRuns(tbl, "ALTER TABLE test.sc_build_immediate_ann " + addAnn, AddIndexPath.LIGHT_AND_BUILD,
                Lists.newArrayList("idx_ann"), Lists.newArrayList("idx_ann"));
    }

    @Test
    public void testAddNgramBfIndexBuildImmediateRejectedLocally() throws Exception {
        OlapTable tbl = createBuildModeTable("sc_build_immediate_ngram");
        String alter = "ALTER TABLE test.sc_build_immediate_ngram ";
        String addNgram = "ADD INDEX ngram_v1 (v1) USING NGRAM_BF PROPERTIES ('gram_size' = '3', 'bf_size' = '256')";

        // Locally only a heavy schema change can add it with the existing data, and that may only link the existing
        // segments, which builds no NGRAM_BF index for them.
        for (String clauses : Lists.newArrayList(addNgram + " BUILD IMMEDIATE",
                "ADD COLUMN x INT, " + addNgram + " BUILD IMMEDIATE")) {
            Exception e = Assertions.assertThrows(Exception.class,
                    () -> alterTable(alter + clauses, connectContext), clauses);
            Assertions.assertTrue(e.getMessage().contains("BUILD IMMEDIATE is not supported for NGRAM_BF index"
                    + " ngram_v1"), e.getMessage());
        }
        Assertions.assertNull(tbl.getColumn("x"));
        Assertions.assertTrue(tbl.getIndexes().isEmpty());

        // BUILD DEFERRED adds it for new data.
        assertAddIndexRuns(tbl, alter + addNgram + " BUILD DEFERRED", AddIndexPath.LIGHT,
                Lists.newArrayList("ngram_v1"), Lists.newArrayList());
    }

    @Test
    public void testAddIndexBuildImmediateRejectedOnRollupColumn() throws Exception {
        dropTable("test.sc_build_immediate_rollup", false);
        createTable("CREATE TABLE test.sc_build_immediate_rollup (k1 INT, v1 VARCHAR(64), v2 VARCHAR(64))"
                + " ENGINE=OLAP\n"
                + "DUPLICATE KEY(k1) DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                + "ROLLUP (r1 (v1, k1))\n"
                + "PROPERTIES ('replication_num' = '1', 'light_schema_change' = 'true');");
        Database db = Env.getCurrentInternalCatalog().getDbOrMetaException("test");
        OlapTable tbl = (OlapTable) db.getTableOrMetaException("sc_build_immediate_rollup", Table.TableType.OLAP);
        String alter = "ALTER TABLE test.sc_build_immediate_rollup ";

        // BUILD INDEX builds only the base tablets, and a schema change gives the rollup tablets no index, so nothing
        // builds the index for a rollup's existing data.
        Exception e = Assertions.assertThrows(Exception.class,
                () -> alterTable(alter + "ADD INDEX idx_v1 (v1) USING INVERTED BUILD IMMEDIATE", connectContext));
        Assertions.assertTrue(e.getMessage().contains("rollup r1 holds"), e.getMessage());
        Assertions.assertTrue(tbl.getIndexes().isEmpty());
        // A column that no rollup holds still gets BUILD INDEX jobs.
        assertAddIndexRuns(tbl, alter + "ADD INDEX idx_v2 (v2) USING INVERTED BUILD IMMEDIATE",
                AddIndexPath.LIGHT_AND_BUILD, Lists.newArrayList("idx_v2"), Lists.newArrayList("idx_v2"));
    }

    @Test
    public void testAddIndexBuildImmediateOnSniiTableWithVariantIndexRunsHeavy() throws Exception {
        dropTable("test.sc_build_immediate_snii_variant", false);
        createTable("CREATE TABLE test.sc_build_immediate_snii_variant (k1 INT, s STRING, v VARIANT,"
                + " INDEX iv (v) USING INVERTED PROPERTIES ('parser' = 'english')) ENGINE=OLAP\n"
                + "DUPLICATE KEY(k1) DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                + "PROPERTIES ('replication_num' = '1', 'light_schema_change' = 'true',"
                + " 'inverted_index_storage_format' = 'SNII');");
        Database db = Env.getCurrentInternalCatalog().getDbOrMetaException("test");
        OlapTable tbl = (OlapTable) db.getTableOrMetaException("sc_build_immediate_snii_variant",
                Table.TableType.OLAP);
        // A BUILD INDEX rewrite of an SNII container keeps only the indexes the rowset schema names, which leaves
        // out the path indexes of the VARIANT index, so the heavy schema change indexes the existing data instead.
        assertAddIndexRuns(tbl, "ALTER TABLE test.sc_build_immediate_snii_variant ADD INDEX is1 (s) USING INVERTED"
                + " BUILD IMMEDIATE", AddIndexPath.HEAVY, Lists.newArrayList("is1"), Lists.newArrayList());
    }

    @Test
    public void testAddIndexBuildImmediateWithStoragePolicyRunsHeavy() throws Exception {
        boolean enableStoragePolicy = Config.enable_storage_policy;
        Config.enable_storage_policy = true;
        try {
            executeSql("CREATE RESOURCE IF NOT EXISTS \"sc_build_immediate_resource\" PROPERTIES("
                    + "\"type\"=\"s3\", \"AWS_REGION\"=\"bj\", \"AWS_ENDPOINT\"=\"bj.s3.example\","
                    + "\"AWS_ROOT_PATH\"=\"path/to/root\", \"AWS_SECRET_KEY\"=\"sk\", \"AWS_ACCESS_KEY\"=\"ak\","
                    + "\"AWS_BUCKET\"=\"test-bucket\", \"s3_validity_check\"=\"false\")");
            executeSql("CREATE STORAGE POLICY IF NOT EXISTS sc_build_immediate_policy PROPERTIES("
                    + "\"storage_resource\"=\"sc_build_immediate_resource\","
                    + "\"cooldown_datetime\"=\"2999-01-01 00:00:00\")");
            dropTable("test.sc_build_immediate_cooled", false);
            createTable("CREATE TABLE test.sc_build_immediate_cooled (k1 INT, v1 STRING) ENGINE=OLAP\n"
                    + "DUPLICATE KEY(k1)\n"
                    + "PARTITION BY RANGE(k1) (PARTITION p1 VALUES LESS THAN (\"10\"),"
                    + " PARTITION p2 VALUES LESS THAN (\"20\"))\n"
                    + "DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                    + "PROPERTIES ('replication_num' = '1', 'light_schema_change' = 'true',"
                    + " 'storage_policy' = 'sc_build_immediate_policy');");
            Database db = Env.getCurrentInternalCatalog().getDbOrMetaException("test");
            OlapTable tbl = (OlapTable) db.getTableOrMetaException("sc_build_immediate_cooled", Table.TableType.OLAP);

            // BUILD INDEX builds only local rowsets, so cooled data needs the heavy schema change.
            assertAddIndexRuns(tbl, "ALTER TABLE test.sc_build_immediate_cooled ADD INDEX idx_v1 (v1) USING INVERTED"
                    + " BUILD IMMEDIATE", AddIndexPath.HEAVY, Lists.newArrayList("idx_v1"), Lists.newArrayList());
        } finally {
            Config.enable_storage_policy = enableStoragePolicy;
        }
    }

    @Test
    public void testStoragePolicyRejectedWhileBuildIndexJobsRun() throws Exception {
        boolean enableStoragePolicy = Config.enable_storage_policy;
        Config.enable_storage_policy = true;
        try {
            executeSql("CREATE RESOURCE IF NOT EXISTS \"sc_build_immediate_resource\" PROPERTIES("
                    + "\"type\"=\"s3\", \"AWS_REGION\"=\"bj\", \"AWS_ENDPOINT\"=\"bj.s3.example\","
                    + "\"AWS_ROOT_PATH\"=\"path/to/root\", \"AWS_SECRET_KEY\"=\"sk\", \"AWS_ACCESS_KEY\"=\"ak\","
                    + "\"AWS_BUCKET\"=\"test-bucket\", \"s3_validity_check\"=\"false\")");
            executeSql("CREATE STORAGE POLICY IF NOT EXISTS sc_build_immediate_policy PROPERTIES("
                    + "\"storage_resource\"=\"sc_build_immediate_resource\","
                    + "\"cooldown_datetime\"=\"2999-01-01 00:00:00\")");
            OlapTable tbl = createBuildModeTable("sc_build_policy_guard");
            Database db = Env.getCurrentInternalCatalog().getDbOrMetaException("test");
            // A build job of p1 still waits for earlier loads.
            Index index = new Index(Env.getCurrentEnv().getNextId(), "idx_v1", Lists.newArrayList("v1"),
                    IndexType.INVERTED, Maps.newHashMap(), "");
            IndexChangeJob job = new IndexChangeJob(Env.getCurrentEnv().getNextId(), db.getId(), tbl.getId(),
                    tbl.getName(), 1000L, 0, Lists.newArrayList(), Lists.newArrayList());
            job.setOriginIndexId(tbl.getBaseIndexId());
            job.setPartitionId(tbl.getPartition("p1").getId());
            job.setPartitionName("p1");
            job.setAlterInvertedIndexInfo(false, Lists.newArrayList(index));
            Env.getCurrentEnv().getSchemaChangeHandler().replayIndexChangeJob(job);

            // BUILD INDEX builds only local rowsets, so data that cools before the job runs would stay unindexed.
            String alter = "ALTER TABLE test.sc_build_policy_guard ";
            for (String clause : Lists.newArrayList("SET ('storage_policy' = 'sc_build_immediate_policy')",
                    "MODIFY PARTITION (p1) SET ('storage_policy' = 'sc_build_immediate_policy')")) {
                Exception e = Assertions.assertThrows(Exception.class,
                        () -> alterTable(alter + clause, connectContext), clause);
                Assertions.assertTrue(e.getMessage().contains("while BUILD INDEX jobs on it have not finished"),
                        e.getMessage());
            }
            Assertions.assertTrue(Strings.isNullOrEmpty(tbl.getStoragePolicy()));

            job.setJobState(IndexChangeJob.JobState.CANCELLED);
            Env.getCurrentEnv().getSchemaChangeHandler().replayIndexChangeJob(job);
        } finally {
            Config.enable_storage_policy = enableStoragePolicy;
        }
    }

    @Test
    public void testAddIndexBuildImmediateRunsHeavyWhileStoragePolicyIsSet() throws Exception {
        boolean enableStoragePolicy = Config.enable_storage_policy;
        Config.enable_storage_policy = true;
        try {
            executeSql("CREATE RESOURCE IF NOT EXISTS \"sc_build_immediate_resource\" PROPERTIES("
                    + "\"type\"=\"s3\", \"AWS_REGION\"=\"bj\", \"AWS_ENDPOINT\"=\"bj.s3.example\","
                    + "\"AWS_ROOT_PATH\"=\"path/to/root\", \"AWS_SECRET_KEY\"=\"sk\", \"AWS_ACCESS_KEY\"=\"ak\","
                    + "\"AWS_BUCKET\"=\"test-bucket\", \"s3_validity_check\"=\"false\")");
            executeSql("CREATE STORAGE POLICY IF NOT EXISTS sc_build_immediate_policy PROPERTIES("
                    + "\"storage_resource\"=\"sc_build_immediate_resource\","
                    + "\"cooldown_datetime\"=\"2999-01-01 00:00:00\")");
            SchemaChangeHandler handler = Env.getCurrentEnv().getSchemaChangeHandler();
            Database db = Env.getCurrentInternalCatalog().getDbOrMetaException("test");

            // A MODIFY PARTITION sends a storage policy to BE before it changes the partition metadata, so data may
            // already cool while the partitions show no policy.
            OlapTable changing = createBuildModeTable("sc_build_immediate_policy_changing");
            Assertions.assertTrue(handler.reserveStoragePolicyChange(db, changing, Lists.newArrayList("p1"),
                    "sc_build_immediate_policy"));
            try {
                assertAddIndexRuns(changing, "ALTER TABLE test.sc_build_immediate_policy_changing ADD INDEX idx_v1"
                        + " (v1) USING INVERTED BUILD IMMEDIATE", AddIndexPath.HEAVY, Lists.newArrayList("idx_v1"),
                        Lists.newArrayList());
            } finally {
                handler.releaseStoragePolicyChange(changing.getId());
            }

            // ALTER TABLE ... SET changes the table policy before the partitions.
            OlapTable tablePolicy = createBuildModeTable("sc_build_immediate_table_policy");
            tablePolicy.setStoragePolicy("sc_build_immediate_policy");
            assertAddIndexRuns(tablePolicy, "ALTER TABLE test.sc_build_immediate_table_policy ADD INDEX idx_v1 (v1)"
                    + " USING INVERTED BUILD IMMEDIATE", AddIndexPath.HEAVY, Lists.newArrayList("idx_v1"),
                    Lists.newArrayList());
        } finally {
            Config.enable_storage_policy = enableStoragePolicy;
        }
    }

    @Test
    public void testAddIndexBuildImmediate() throws Exception {
        boolean enableAddIndexForNewData = connectContext.getSessionVariable().isEnableAddIndexForNewData();
        connectContext.getSessionVariable().setEnableAddIndexForNewData(true);
        try {
            // Where adding an index is light by default, IMMEDIATE also builds every partition's existing data.
            OlapTable built = createBuildModeTable("sc_build_immediate_jobs");
            assertAddIndexRuns(built, "ALTER TABLE test.sc_build_immediate_jobs ADD INDEX idx_v1 (v1) USING INVERTED"
                    + " PROPERTIES ('parser' = 'english') BUILD IMMEDIATE",
                    AddIndexPath.LIGHT_AND_BUILD, Lists.newArrayList("idx_v1"), Lists.newArrayList("idx_v1"));
            // Only the IMMEDIATE index of a statement gets build jobs.
            assertAddIndexRuns(built, "ALTER TABLE test.sc_build_immediate_jobs"
                    + " ADD INDEX idx_v2 (v2) USING INVERTED BUILD DEFERRED,"
                    + " ADD INDEX idx_v3 (v3) USING INVERTED BUILD IMMEDIATE",
                    AddIndexPath.LIGHT_AND_BUILD, Lists.newArrayList("idx_v2", "idx_v3"),
                    Lists.newArrayList("idx_v3"));

            // Where adding an index is heavy by default, IMMEDIATE keeps the heavy schema change.
            OlapTable heavy = createBuildModeTable("sc_build_immediate_heavy");
            assertAddIndexRuns(heavy, "CREATE INDEX bf_v1 ON test.sc_build_immediate_heavy (v1) USING BLOOMFILTER"
                    + " BUILD IMMEDIATE", AddIndexPath.HEAVY, Lists.newArrayList("bf_v1"), Lists.newArrayList());
            // Combined with a column change, the statement runs as one heavy schema change.
            assertAddIndexRuns(heavy, "ALTER TABLE test.sc_build_immediate_heavy ADD COLUMN x INT,"
                    + " ADD INDEX idx_v2 (v2) USING INVERTED BUILD IMMEDIATE",
                    AddIndexPath.HEAVY, Lists.newArrayList("idx_v2"), Lists.newArrayList());
            Assertions.assertNotNull(heavy.getColumn("x"));

            boolean enableLightIndexChange = Config.enable_light_index_change;
            Config.enable_light_index_change = false;
            try {
                assertAddIndexRuns(heavy, "CREATE INDEX idx_v3 ON test.sc_build_immediate_heavy (v3) USING INVERTED"
                        + " BUILD IMMEDIATE", AddIndexPath.HEAVY, Lists.newArrayList("idx_v3"),
                        Lists.newArrayList());
            } finally {
                Config.enable_light_index_change = enableLightIndexChange;
            }
        } finally {
            connectContext.getSessionVariable().setEnableAddIndexForNewData(enableAddIndexForNewData);
        }
    }

    @Test
    public void testDropIndexOnPartitionRejectsPartitionThatMayHoldRemoteData() throws Exception {
        boolean enableStoragePolicy = Config.enable_storage_policy;
        Config.enable_storage_policy = true;
        try {
            createDropIndexCooledPolicy();
            String tableName = "sc_drop_index_cooled";
            dropTable("test." + tableName, false);
            createTable("CREATE TABLE test." + tableName + " (k1 INT, v1 STRING,"
                    + " INDEX idx_v1 (v1) USING INVERTED) ENGINE=OLAP\n"
                    + "DUPLICATE KEY(k1)\n"
                    + "PARTITION BY RANGE(k1) ("
                    + "PARTITION p1 VALUES LESS THAN (\"10\") (\"storage_policy\" = \"sc_drop_index_cooled_policy\"),"
                    + " PARTITION p2 VALUES LESS THAN (\"20\"), PARTITION p3 VALUES LESS THAN (\"30\"))\n"
                    + "DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                    + "PROPERTIES ('replication_num' = '1', 'light_schema_change' = 'true');");
            Database db = Env.getCurrentInternalCatalog().getDbOrMetaException("test");
            OlapTable tbl = (OlapTable) db.getTableOrMetaException(tableName, Table.TableType.OLAP);
            SchemaChangeHandler handler = Env.getCurrentEnv().getSchemaChangeHandler();

            // p1 has a storage policy, so its rowsets can move to remote storage at any time. p2 has no policy but
            // reports remote data, as a partition does whose policy was cancelled after some data cooled.
            Assertions.assertEquals("sc_drop_index_cooled_policy",
                    tbl.getPartitionInfo().getDataProperty(tbl.getPartition("p1").getId()).getStoragePolicy());
            Partition p2 = tbl.getPartition("p2");
            Assertions.assertEquals("", tbl.getPartitionInfo().getDataProperty(p2.getId()).getStoragePolicy());
            Tablet p2Tablet = p2.getBaseIndex().getTablets().get(0);
            Replica p2Replica = p2Tablet.getReplicas().get(0);
            p2Tablet.setCooldownConf(p2Replica.getId(), 1L);
            p2Replica.setRemoteDataSize(1024L);
            Assertions.assertEquals(1024L, p2.getRemoteDataSize());

            int indexChangeJobCount = handler.getIndexChangeJobs().size();
            String[][] partitionsAndError = {
                    {"p1", "partition p1 because it has a storage policy or data in remote storage"},
                    {"p2", "partition p2 because it has a storage policy or data in remote storage"},
                    {"p3, p1", "partition p1 because it has a storage policy or data in remote storage"}};
            for (String[] pe : partitionsAndError) {
                String sql = "ALTER TABLE test." + tableName + " DROP INDEX idx_v1 PARTITION (" + pe[0] + ")";
                Exception e = Assertions.assertThrows(Exception.class, () -> alterTable(sql, connectContext));
                Assertions.assertTrue(e.getMessage().contains("DROP INDEX ON PARTITION is not supported for " + pe[1]),
                        e.getMessage());
            }
            Assertions.assertEquals(indexChangeJobCount, handler.getIndexChangeJobs().size());

            // A partition that can only hold local data still gets its partition scoped drop job.
            alterTable("ALTER TABLE test." + tableName + " DROP INDEX idx_v1 PARTITION (p3)", connectContext);
            Assertions.assertEquals(indexChangeJobCount + 1, handler.getIndexChangeJobs().size());
            Assertions.assertEquals(Lists.newArrayList("idx_v1"),
                    tbl.getIndexes().stream().map(Index::getIndexName).collect(Collectors.toList()));
        } finally {
            Config.enable_storage_policy = enableStoragePolicy;
        }
    }

    @Test
    public void testDropIndexOnPartitionRejectsPartitionGettingTablePolicy() throws Exception {
        boolean enableStoragePolicy = Config.enable_storage_policy;
        Config.enable_storage_policy = true;
        try {
            createDropIndexCooledPolicy();
            String tableName = "sc_drop_index_table_policy";
            dropTable("test." + tableName, false);
            createTable("CREATE TABLE test." + tableName + " (k1 INT, v1 STRING,"
                    + " INDEX idx_v1 (v1) USING INVERTED) ENGINE=OLAP\n"
                    + "DUPLICATE KEY(k1)\n"
                    + "PARTITION BY RANGE(k1) (PARTITION p1 VALUES LESS THAN (\"10\"))\n"
                    + "DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                    + "PROPERTIES ('replication_num' = '1', 'light_schema_change' = 'true',"
                    + " 'storage_policy' = '" + DROP_INDEX_COOLED_POLICY + "');");
            // An empty storage policy leaves the new partition's data property empty, but its tablets still get
            // the table's policy.
            alterTable("ALTER TABLE test." + tableName + " ADD PARTITION p2 VALUES LESS THAN (\"20\")"
                    + " DISTRIBUTED BY HASH(k1) BUCKETS 1 PROPERTIES ('storage_policy' = '')", connectContext);
            Database db = Env.getCurrentInternalCatalog().getDbOrMetaException("test");
            OlapTable tbl = (OlapTable) db.getTableOrMetaException(tableName, Table.TableType.OLAP);
            Assertions.assertEquals("",
                    tbl.getPartitionInfo().getDataProperty(tbl.getPartition("p2").getId()).getStoragePolicy());

            SchemaChangeHandler handler = Env.getCurrentEnv().getSchemaChangeHandler();
            int indexChangeJobCount = handler.getIndexChangeJobs().size();
            String sql = "ALTER TABLE test." + tableName + " DROP INDEX idx_v1 PARTITION (p2)";
            Exception e = Assertions.assertThrows(Exception.class, () -> alterTable(sql, connectContext));
            Assertions.assertTrue(e.getMessage().contains("DROP INDEX ON PARTITION is not supported for partition p2"
                    + " because it has a storage policy or data in remote storage"), e.getMessage());
            Assertions.assertEquals(indexChangeJobCount, handler.getIndexChangeJobs().size());
        } finally {
            Config.enable_storage_policy = enableStoragePolicy;
        }
    }

    @Test
    public void testPartitionDropKeepsTableWideBuildAndPendingGuards() throws Exception {
        boolean enableStoragePolicy = Config.enable_storage_policy;
        boolean runningUnitTest = FeConstants.runningUnitTest;
        Config.enable_storage_policy = true;
        FeConstants.runningUnitTest = true;
        try {
            createDropIndexCooledPolicy();
            String tableName = "sc_drop_build_policy_scope";
            dropTable("test." + tableName, false);
            createTable("CREATE TABLE test." + tableName + " (k1 INT, vi INT NULL, v1 STRING, v2 STRING, v3 STRING,"
                    + " INDEX idx_v2 (v2) USING INVERTED, INDEX idx_v3 (v3) USING INVERTED) ENGINE=OLAP "
                    + "DUPLICATE KEY(k1) PARTITION BY RANGE(k1) (PARTITION p1 VALUES LESS THAN (10),"
                    + " PARTITION p2 VALUES LESS THAN (20)) DISTRIBUTED BY HASH(k1) BUCKETS 1 "
                    + "PROPERTIES ('replication_num' = '1', 'light_schema_change' = 'true')");
            Database db = Env.getCurrentInternalCatalog().getDbOrMetaException("test");
            OlapTable tbl = (OlapTable) db.getTableOrMetaException(tableName, Table.TableType.OLAP);
            String alter = "ALTER TABLE test." + tableName + " ";
            String setP2 = alter + "MODIFY PARTITION (p2) SET ('storage_policy' = '" + DROP_INDEX_COOLED_POLICY + "')";
            alterTable(alter + "DROP INDEX idx_v2 PARTITION (p1)", connectContext);
            IndexChangeJob drop = getIndexChangeJobs(tbl).get(0);
            Assertions.assertTrue(drop.isPartitionIndexDrop(tbl));
            expectException(alter + "MODIFY COLUMN vi BIGINT NULL",
                    "has build index job, schema change is not allowed");

            // A real BUILD of a different index on p1 still blocks a policy on p2, even with no pending builds.
            runCommand("BUILD INDEX idx_v3 ON test." + tableName + " PARTITION (p1)");
            IndexChangeJob build = getIndexChangeJobs(tbl).stream().filter(job -> !job.isPartitionIndexDrop(tbl))
                    .findFirst().orElseThrow();
            Assertions.assertTrue(build.getAlterInvertedIndexesInfo().startsWith("[ADD "));
            Assertions.assertFalse(tbl.hasPendingIndexBuilds());
            expectException(setP2, "while BUILD INDEX jobs on it have not finished");
            build.cancel("test");

            // Keep only p1 pending after a replay with no corresponding build job.
            Index index = replayBuildImmediateAddIndex(db, tbl);
            tbl.removePendingIndexBuilds(Lists.newArrayList(index.getIndexId()), tbl.getPartition("p2").getId());
            Assertions.assertTrue(tbl.hasPendingIndexBuilds());
            expectException(setP2, "while BUILD INDEX jobs on it have not finished");
            Assertions.assertEquals("", getPartitionStoragePolicy(tbl, "p2"));

            tbl.removePendingIndexBuilds(Lists.newArrayList(index.getIndexId()), tbl.getPartition("p1").getId());
            Assertions.assertFalse(tbl.hasPendingIndexBuilds());
            Assertions.assertFalse(drop.isDone());
            alterTable(setP2, connectContext);
            Assertions.assertEquals(DROP_INDEX_COOLED_POLICY, getPartitionStoragePolicy(tbl, "p2"));
            Assertions.assertEquals("", getPartitionStoragePolicy(tbl, "p1"));
            drop.cancel("test");
        } finally {
            FeConstants.runningUnitTest = runningUnitTest;
            Config.enable_storage_policy = enableStoragePolicy;
        }
    }

    @Test
    public void testStoragePolicyRejectedWhileDropIndexOnPartitionIsUnfinished() throws Exception {
        boolean enableStoragePolicy = Config.enable_storage_policy;
        boolean runningUnitTest = FeConstants.runningUnitTest;
        Config.enable_storage_policy = true;
        // Do not send the tablet meta updates to the mocked backend.
        FeConstants.runningUnitTest = true;
        String tableName = "sc_drop_index_pending_policy";
        Database db = Env.getCurrentInternalCatalog().getDbOrMetaException("test");
        long txnId = -1;
        try {
            createDropIndexCooledPolicy();
            dropTable("test." + tableName, false);
            createTable("CREATE TABLE test." + tableName + " (k1 INT, v1 STRING,"
                    + " INDEX idx_v1 (v1) USING INVERTED) ENGINE=OLAP\n"
                    + "DUPLICATE KEY(k1)\n"
                    + "PARTITION BY RANGE(k1) ("
                    + "PARTITION p1 VALUES LESS THAN (\"10\"), PARTITION p2 VALUES LESS THAN (\"20\"))\n"
                    + "DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                    + "PROPERTIES ('replication_num' = '1', 'light_schema_change' = 'true');");
            OlapTable tbl = (OlapTable) db.getTableOrMetaException(tableName, Table.TableType.OLAP);
            // A load that began before the drop keeps its job waiting.
            txnId = beginLoad(db, tbl);
            alterTable("ALTER TABLE test." + tableName + " DROP INDEX idx_v1 PARTITION (p1)", connectContext);
            List<IndexChangeJob> jobs = getIndexChangeJobs(tbl);
            Assertions.assertEquals(1, jobs.size());
            IndexChangeJob job = jobs.get(0);
            job.run();
            Assertions.assertEquals(IndexChangeJob.JobState.WAITING_TXN, job.getJobState());

            String setPolicy = " SET ('storage_policy' = '" + DROP_INDEX_COOLED_POLICY + "')";
            for (String sql : Lists.newArrayList(
                    "ALTER TABLE test." + tableName + " MODIFY PARTITION (p1)" + setPolicy,
                    "ALTER TABLE test." + tableName + " MODIFY PARTITION (*)" + setPolicy,
                    "ALTER TABLE test." + tableName + setPolicy)) {
                Exception e = Assertions.assertThrows(Exception.class, () -> alterTable(sql, connectContext), sql);
                Assertions.assertTrue(e.getMessage().contains("partition p1 of table " + tableName
                        + " has an unfinished DROP INDEX ... PARTITION job"), e.getMessage());
            }
            Assertions.assertEquals("", getPartitionStoragePolicy(tbl, "p1"));
            Assertions.assertEquals("", getPartitionStoragePolicy(tbl, "p2"));
            Assertions.assertEquals("", tbl.getStoragePolicy());

            // A partition without such a job can get a storage policy, and so can p1 once its job is done.
            alterTable("ALTER TABLE test." + tableName + " MODIFY PARTITION (p2)" + setPolicy, connectContext);
            Assertions.assertEquals(DROP_INDEX_COOLED_POLICY, getPartitionStoragePolicy(tbl, "p2"));
            job.cancel("test");
            alterTable("ALTER TABLE test." + tableName + " MODIFY PARTITION (p1)" + setPolicy, connectContext);
            Assertions.assertEquals(DROP_INDEX_COOLED_POLICY, getPartitionStoragePolicy(tbl, "p1"));
        } finally {
            if (txnId >= 0) {
                Env.getCurrentGlobalTransactionMgr().abortTransaction(db.getId(), txnId, "test done");
            }
            FeConstants.runningUnitTest = runningUnitTest;
            Config.enable_storage_policy = enableStoragePolicy;
        }
    }

    @Test
    public void testStoragePolicyRejectedAfterRenamingPartitionWithRunningDropIndexJob() throws Exception {
        boolean enableStoragePolicy = Config.enable_storage_policy;
        boolean runningUnitTest = FeConstants.runningUnitTest;
        Config.enable_storage_policy = true;
        // Keep the index tasks and tablet meta updates out of the mocked backend.
        FeConstants.runningUnitTest = true;
        String tableName = "sc_drop_index_renamed_policy";
        IndexChangeJob job = null;
        try {
            createDropIndexCooledPolicy();
            dropTable("test." + tableName, false);
            createTable("CREATE TABLE test." + tableName + " (k1 INT, v1 STRING,"
                    + " INDEX idx_v1 (v1) USING INVERTED) ENGINE=OLAP\n"
                    + "DUPLICATE KEY(k1)\n"
                    + "PARTITION BY RANGE(k1) ("
                    + "PARTITION p1 VALUES LESS THAN (\"10\"), PARTITION p2 VALUES LESS THAN (\"20\"))\n"
                    + "DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                    + "PROPERTIES ('replication_num' = '1', 'light_schema_change' = 'true');");
            Database db = Env.getCurrentInternalCatalog().getDbOrMetaException("test");
            OlapTable tbl = (OlapTable) db.getTableOrMetaException(tableName, Table.TableType.OLAP);

            alterTable("ALTER TABLE test." + tableName + " DROP INDEX idx_v1 PARTITION (p1)", connectContext);
            List<IndexChangeJob> jobs = getIndexChangeJobs(tbl);
            Assertions.assertEquals(1, jobs.size());
            job = jobs.get(0);
            job.run();
            Assertions.assertEquals(IndexChangeJob.JobState.RUNNING, job.getJobState());

            // Renaming the partition updates the table catalog while the job keeps its creation-time partitionName.
            alterTable("ALTER TABLE test." + tableName + " RENAME PARTITION p1 p_new", connectContext);
            Assertions.assertEquals("p1", job.getPartitionName());
            Assertions.assertNull(tbl.getPartition("p1"));
            Assertions.assertNotNull(tbl.getPartition("p_new"));

            String setPolicy = " SET ('storage_policy' = '" + DROP_INDEX_COOLED_POLICY + "')";
            for (String sql : Lists.newArrayList(
                    "ALTER TABLE test." + tableName + " MODIFY PARTITION (p_new)" + setPolicy,
                    "ALTER TABLE test." + tableName + " MODIFY PARTITION (*)" + setPolicy,
                    "ALTER TABLE test." + tableName + setPolicy)) {
                Exception e = Assertions.assertThrows(Exception.class, () -> alterTable(sql, connectContext), sql);
                Assertions.assertTrue(e.getMessage().contains("partition p_new of table " + tableName
                        + " has an unfinished DROP INDEX ... PARTITION job"), e.getMessage());
            }
            Assertions.assertEquals("", getPartitionStoragePolicy(tbl, "p_new"));
            Assertions.assertEquals("", getPartitionStoragePolicy(tbl, "p2"));
            Assertions.assertEquals("", tbl.getStoragePolicy());

            alterTable("ALTER TABLE test." + tableName + " MODIFY PARTITION (p2)" + setPolicy, connectContext);
            Assertions.assertEquals(DROP_INDEX_COOLED_POLICY, getPartitionStoragePolicy(tbl, "p2"));
            job.cancel("test");
            alterTable("ALTER TABLE test." + tableName + " MODIFY PARTITION (p_new)" + setPolicy, connectContext);
            Assertions.assertEquals(DROP_INDEX_COOLED_POLICY, getPartitionStoragePolicy(tbl, "p_new"));
        } finally {
            if (job != null && !job.isDone()) {
                job.cancel("test done");
            }
            FeConstants.runningUnitTest = runningUnitTest;
            Config.enable_storage_policy = enableStoragePolicy;
        }
    }

    @Test
    public void testDropIndexOnPartitionJobCancelledIfPartitionMayHoldRemoteDataWhenItStarts() throws Exception {
        boolean enableStoragePolicy = Config.enable_storage_policy;
        boolean runningUnitTest = FeConstants.runningUnitTest;
        Config.enable_storage_policy = true;
        // Keep the index tasks out of the mocked backend.
        FeConstants.runningUnitTest = true;
        String tableName = "sc_drop_index_recheck";
        Database db = Env.getCurrentInternalCatalog().getDbOrMetaException("test");
        long txnId = -1;
        try {
            createDropIndexCooledPolicy();
            dropTable("test." + tableName, false);
            createTable("CREATE TABLE test." + tableName + " (k1 INT, v1 STRING, v2 STRING,"
                    + " INDEX idx_v1 (v1) USING INVERTED, INDEX idx_v2 (v2) USING INVERTED) ENGINE=OLAP\n"
                    + "DUPLICATE KEY(k1)\n"
                    + "PARTITION BY RANGE(k1) (PARTITION p1 VALUES LESS THAN (\"10\"),"
                    + " PARTITION p2 VALUES LESS THAN (\"20\"), PARTITION p3 VALUES LESS THAN (\"30\"))\n"
                    + "DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                    + "PROPERTIES ('replication_num' = '1', 'light_schema_change' = 'true');");
            OlapTable tbl = (OlapTable) db.getTableOrMetaException(tableName, Table.TableType.OLAP);
            txnId = beginLoad(db, tbl);
            alterTable("ALTER TABLE test." + tableName + " DROP INDEX idx_v1 PARTITION (p1, p2, p3)", connectContext);

            // While the jobs wait for the load, p1 gets a storage policy that reached the BE before the drop
            // checked it, and p2 reports data that cooled before its policy was cancelled.
            tbl.getPartitionInfo().getDataProperty(tbl.getPartition("p1").getId())
                    .setStoragePolicy(DROP_INDEX_COOLED_POLICY);
            Tablet p2Tablet = tbl.getPartition("p2").getBaseIndex().getTablets().get(0);
            Replica p2Replica = p2Tablet.getReplicas().get(0);
            p2Tablet.setCooldownConf(p2Replica.getId(), 1L);
            p2Replica.setRemoteDataSize(1024L);
            // A table wide drop removes idx_v2 from the schema, so its jobs run wherever the data is.
            alterTable("ALTER TABLE test." + tableName + " DROP INDEX idx_v2", connectContext);
            // The light index change records a schema change job, which the other tests count.
            jobSize++;
            Env.getCurrentGlobalTransactionMgr().abortTransaction(db.getId(), txnId, "let the jobs start");
            txnId = -1;

            List<IndexChangeJob> jobs = getIndexChangeJobs(tbl);
            Assertions.assertEquals(6, jobs.size());
            for (IndexChangeJob job : jobs) {
                job.run();
                String indexName = ((List<Index>) Deencapsulation.getField(job, "alterInvertedIndexes")).get(0)
                        .getIndexName();
                String partitionName = job.getPartitionName();
                String errMsg = Deencapsulation.getField(job, "errMsg");
                if (indexName.equals("idx_v1") && !partitionName.equals("p3")) {
                    Assertions.assertEquals(IndexChangeJob.JobState.CANCELLED, job.getJobState(), partitionName);
                    Assertions.assertTrue(errMsg.contains("DROP INDEX ON PARTITION is not supported for partition "
                            + partitionName + " because it has a storage policy or data in remote storage"), errMsg);
                } else {
                    Assertions.assertEquals(IndexChangeJob.JobState.RUNNING, job.getJobState(),
                            indexName + " " + partitionName + " " + errMsg);
                }
            }
        } finally {
            if (txnId >= 0) {
                Env.getCurrentGlobalTransactionMgr().abortTransaction(db.getId(), txnId, "test done");
            }
            FeConstants.runningUnitTest = runningUnitTest;
            Config.enable_storage_policy = enableStoragePolicy;
        }
    }

    private void createDropIndexCooledPolicy() throws Exception {
        executeSql("CREATE RESOURCE IF NOT EXISTS \"sc_drop_index_cooled_resource\" PROPERTIES("
                + "\"type\"=\"s3\", \"AWS_REGION\"=\"bj\", \"AWS_ENDPOINT\"=\"bj.s3.example\","
                + "\"AWS_ROOT_PATH\"=\"path/to/root\", \"AWS_SECRET_KEY\"=\"sk\", \"AWS_ACCESS_KEY\"=\"ak\","
                + "\"AWS_BUCKET\"=\"test-bucket\", \"s3_validity_check\"=\"false\")");
        executeSql("CREATE STORAGE POLICY IF NOT EXISTS " + DROP_INDEX_COOLED_POLICY + " PROPERTIES("
                + "\"storage_resource\"=\"sc_drop_index_cooled_resource\","
                + "\"cooldown_datetime\"=\"2999-01-01 00:00:00\")");
    }

    private static long beginLoad(Database db, OlapTable tbl) throws Exception {
        return Env.getCurrentGlobalTransactionMgr().beginTransaction(db.getId(), Lists.newArrayList(tbl.getId()),
                "sc_drop_index_load_" + System.nanoTime(),
                new TransactionState.TxnCoordinator(TransactionState.TxnSourceType.FE, 0, "localfe",
                        System.currentTimeMillis()),
                TransactionState.LoadJobSourceType.FRONTEND, Config.stream_load_default_timeout_second);
    }

    private static List<IndexChangeJob> getIndexChangeJobs(OlapTable tbl) {
        return Env.getCurrentEnv().getSchemaChangeHandler().getIndexChangeJobs().values().stream()
                .filter(job -> job.getTableId() == tbl.getId()).collect(Collectors.toList());
    }

    private static String getPartitionStoragePolicy(OlapTable tbl, String partitionName) {
        return tbl.getPartitionInfo().getDataProperty(tbl.getPartition(partitionName).getId()).getStoragePolicy();
    }

    @Test
    public void testIndexJobStatementsRejectedWhenLightIndexChangeDisabled() throws Exception {
        String tableName = "sc_index_job_light_change_off";
        dropTable("test." + tableName, false);
        createTable("CREATE TABLE test." + tableName + " (\n"
                + "k1 INT,\n"
                + "v1 STRING,\n"
                + "INDEX idx_v1 (v1) USING INVERTED\n"
                + ") ENGINE=OLAP\n"
                + "DUPLICATE KEY(k1)\n"
                + "PARTITION BY RANGE(k1) (PARTITION p1 VALUES LESS THAN (\"10\"),"
                + " PARTITION p2 VALUES LESS THAN (\"20\"))\n"
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                + "PROPERTIES ('replication_num' = '1', 'light_schema_change' = 'true');");

        SchemaChangeHandler handler = Env.getCurrentEnv().getSchemaChangeHandler();
        int indexChangeJobCount = handler.getIndexChangeJobs().size();
        boolean enableLightIndexChange = Config.enable_light_index_change;
        Config.enable_light_index_change = false;
        try {
            // These statements only run as index change jobs, so they must fail instead of returning OK.
            for (String sql : Lists.newArrayList(
                    "BUILD INDEX idx_v1 ON test." + tableName,
                    "BUILD INDEX idx_v1 ON test." + tableName + " PARTITION (p1)",
                    "ALTER TABLE test." + tableName + " DROP INDEX idx_v1 PARTITION (p1)")) {
                Exception e = Assertions.assertThrows(Exception.class, () -> executeNereidsSql(sql), sql);
                Assertions.assertTrue(e.getMessage().contains("require enable_light_index_change=true"),
                        e.getMessage());
            }
        } finally {
            Config.enable_light_index_change = enableLightIndexChange;
        }
        Assertions.assertEquals(indexChangeJobCount, handler.getIndexChangeJobs().size());
    }

    @Test
    public void testLightIndexChangeWithHeavyWorkRunsHeavySchemaChange() throws Exception {
        String tableName = "sc_light_index_with_heavy_work";
        dropTable("test." + tableName, false);
        createTable("CREATE TABLE test." + tableName + " (\n"
                + "k1 INT,\n"
                + "vi INT,\n"
                + "v1 STRING,\n"
                + "v2 STRING,\n"
                + "v3 STRING,\n"
                + "INDEX idx_v1 (v1) USING INVERTED,\n"
                + "INDEX idx_v3 (v3) USING INVERTED\n"
                + ") ENGINE=OLAP\n"
                + "DUPLICATE KEY(k1)\n"
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                + "PROPERTIES ('replication_num' = '1', 'light_schema_change' = 'true');");

        Database db = Env.getCurrentInternalCatalog().getDbOrMetaException("test");
        OlapTable tbl = (OlapTable) db.getTableOrMetaException(tableName, Table.TableType.OLAP);
        SchemaChangeHandler handler = Env.getCurrentEnv().getSchemaChangeHandler();
        String alterPrefix = "ALTER TABLE test." + tableName + " ";

        // A type change needs a BE conversion job, so the light DROP INDEX must not publish the shadow schema.
        assertRunsHeavySchemaChange(handler, tbl, alterPrefix + "MODIFY COLUMN vi BIGINT NULL, DROP INDEX idx_v1");
        Assertions.assertEquals(PrimitiveType.BIGINT, tbl.getColumn("vi").getType().getPrimitiveType());
        Assertions.assertTrue(tbl.getBaseSchema(true).stream()
                .noneMatch(column -> column.getName().startsWith(SchemaChangeHandler.SHADOW_NAME_PREFIX)));
        Assertions.assertTrue(tbl.getIndexes().stream().noneMatch(idx -> idx.getIndexName().equals("idx_v1")));

        // Without new-data-only indexing, the BLOOMFILTER index has to be built for the existing data too.
        boolean enableAddIndexForNewData = connectContext.getSessionVariable().isEnableAddIndexForNewData();
        connectContext.getSessionVariable().setEnableAddIndexForNewData(false);
        try {
            assertRunsHeavySchemaChange(handler, tbl,
                    alterPrefix + "ADD INDEX bf_v2 (v2) USING BLOOMFILTER, DROP INDEX idx_v3");
        } finally {
            connectContext.getSessionVariable().setEnableAddIndexForNewData(enableAddIndexForNewData);
        }
        Assertions.assertEquals(Lists.newArrayList("bf_v2"),
                tbl.getIndexes().stream().map(Index::getIndexName).collect(Collectors.toList()));
    }

    // Runs the statement and checks it ran as a heavy schema change job, not as a light index change that
    // publishes the schema at once and submits index delete jobs.
    private void assertRunsHeavySchemaChange(SchemaChangeHandler handler, OlapTable tbl, String sql)
            throws Exception {
        Set<Long> alterJobIdsBefore = Sets.newHashSet(handler.getAlterJobsV2().keySet());
        long indexChangeJobsOfTable = handler.getIndexChangeJobs().values().stream()
                .filter(job -> job.getTableId() == tbl.getId()).count();

        alterTable(sql, connectContext);
        jobSize++;

        List<AlterJobV2> newJobs = handler.getAlterJobsV2().values().stream()
                .filter(job -> job.getTableId() == tbl.getId() && !alterJobIdsBefore.contains(job.getJobId()))
                .collect(Collectors.toList());
        Assertions.assertEquals(1, newJobs.size());
        Assertions.assertEquals(indexChangeJobsOfTable, handler.getIndexChangeJobs().values().stream()
                .filter(job -> job.getTableId() == tbl.getId()).count());
        waitAlterJobDone(handler.getAlterJobsV2());
    }

    @Test
    public void testAddInvertedIndexStoresCanonicalBuiltinAnalyzer() throws Exception {
        createAnalyzerAliasTable("sc_ik_alias");
        alterTable("alter table test.sc_ik_alias add index idx_upper(c1) using inverted "
                + "properties(\"analyzer\"=\"IK\")", connectContext);
        jobSize++;
        waitAlterJobDone(Env.getCurrentEnv().getSchemaChangeHandler().getAlterJobsV2());

        OlapTable tbl = (OlapTable) Env.getCurrentInternalCatalog().getDbOrMetaException("test")
                .getTableOrMetaException("sc_ik_alias", Table.TableType.OLAP);
        tbl.readLock();
        try {
            Assertions.assertEquals(1, tbl.getIndexes().size());
            Assertions.assertEquals("ik", tbl.getIndexes().get(0).getProperties().get("analyzer"));
        } finally {
            tbl.readUnlock();
        }
        expectException("alter table test.sc_ik_alias add index idx_lower(c1) using inverted "
                + "properties(\"analyzer\"=\"ik\")", "already exists");
        expectException("alter table test.sc_ik_alias add index idx_c2_lower(c2) using inverted "
                + "properties(\"analyzer\"=\"ik\"), add index idx_c2_upper(c2) using inverted "
                + "properties(\"analyzer\"=\"IK\")", "already exists");

        IllegalStateException createError = Assertions.assertThrows(IllegalStateException.class,
                () -> executeNereidsSql("CREATE TABLE test.sc_ik_alias_create (k INT, c1 VARCHAR(100),\n"
                        + "INDEX idx_lower(c1) USING INVERTED PROPERTIES('analyzer' = 'ik'),\n"
                        + "INDEX idx_upper(c1) USING INVERTED PROPERTIES('analyzer' = 'IK'))\n"
                        + "DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1\n"
                        + "PROPERTIES ('replication_num' = '1')"));
        Assertions.assertTrue(createError.getMessage().contains("cannot have multiple inverted indexes"),
                createError.getMessage());
    }

    @Test
    public void testAddInvertedIndexRejectsEquivalentComponentAliases() throws Exception {
        createAnalyzerAliasTable("sc_component_alias");
        IndexPolicyMgr policyMgr = Env.getCurrentEnv().getIndexPolicyMgr();
        replayAliasPolicy(policyMgr, "alter_ngram_ld", IndexPolicyTypeEnum.TOKENIZER,
                Map.of("type", "ngram", "token_chars", "letter,digit"));
        replayAliasPolicy(policyMgr, "alter_ngram_dll", IndexPolicyTypeEnum.TOKENIZER,
                Map.of("type", "ngram", "token_chars", "digit,letter,letter"));
        replayAliasPolicy(policyMgr, "alter_ngram_ld_analyzer", IndexPolicyTypeEnum.ANALYZER,
                Map.of("tokenizer", "alter_ngram_ld"));
        replayAliasPolicy(policyMgr, "alter_ngram_dll_analyzer", IndexPolicyTypeEnum.ANALYZER,
                Map.of("tokenizer", "alter_ngram_dll"));
        replayAliasPolicy(policyMgr, "alter_nfd", IndexPolicyTypeEnum.CHAR_FILTER,
                Map.of("type", "icu_normalizer", "name", "nfd"));
        replayAliasPolicy(policyMgr, "alter_nfd_decompose", IndexPolicyTypeEnum.CHAR_FILTER,
                Map.of("type", "icu_normalizer", "name", "nfd", "mode", "decompose"));
        replayAliasPolicy(policyMgr, "alter_nfd_analyzer", IndexPolicyTypeEnum.ANALYZER,
                Map.of("tokenizer", "standard", "char_filter", "alter_nfd"));
        replayAliasPolicy(policyMgr, "alter_nfd_decompose_analyzer", IndexPolicyTypeEnum.ANALYZER,
                Map.of("tokenizer", "standard", "char_filter", "alter_nfd_decompose"));

        expectException("alter table test.sc_component_alias add index idx_ld(c1) using inverted "
                + "properties(\"analyzer\"=\"alter_ngram_ld_analyzer\"), add index idx_dll(c1) using inverted "
                + "properties(\"analyzer\"=\"alter_ngram_dll_analyzer\")", "already exists");
        expectException("alter table test.sc_component_alias add index idx_nfd(c2) using inverted "
                + "properties(\"analyzer\"=\"alter_nfd_analyzer\"), add index idx_nfd_decompose(c2) using inverted "
                + "properties(\"analyzer\"=\"alter_nfd_decompose_analyzer\")", "already exists");
    }

    @Test
    public void testAddInvertedIndexRejectsBufferSizeAndCaseFoldAliases() throws Exception {
        createAnalyzerAliasTable("sc_fold_alias");
        IndexPolicyMgr policyMgr = Env.getCurrentEnv().getIndexPolicyMgr();
        replayAliasPolicy(policyMgr, "alter_keyword_256", IndexPolicyTypeEnum.TOKENIZER,
                Map.of("type", "keyword", "buffer_size", "256"));
        replayAliasPolicy(policyMgr, "alter_keyword_512", IndexPolicyTypeEnum.TOKENIZER,
                Map.of("type", "keyword", "buffer_size", "512"));
        replayAliasPolicy(policyMgr, "alter_keyword_256_analyzer", IndexPolicyTypeEnum.ANALYZER,
                Map.of("tokenizer", "alter_keyword_256"));
        replayAliasPolicy(policyMgr, "alter_keyword_512_analyzer", IndexPolicyTypeEnum.ANALYZER,
                Map.of("tokenizer", "alter_keyword_512"));
        replayAliasPolicy(policyMgr, "alter_lower_a", IndexPolicyTypeEnum.CHAR_FILTER,
                Map.of("type", "char_replace", "pattern", "A", "replacement", "a"));
        replayAliasPolicy(policyMgr, "alter_x_to_y", IndexPolicyTypeEnum.CHAR_FILTER,
                Map.of("type", "char_replace", "pattern", "x", "replacement", "y"));
        replayAliasPolicy(policyMgr, "alter_fold", IndexPolicyTypeEnum.CHAR_FILTER,
                Map.of("type", "icu_normalizer"));
        replayAliasPolicy(policyMgr, "alter_x_fold_analyzer", IndexPolicyTypeEnum.ANALYZER,
                Map.of("tokenizer", "keyword", "char_filter", "alter_x_to_y,alter_fold"));
        replayAliasPolicy(policyMgr, "alter_lower_x_fold_analyzer", IndexPolicyTypeEnum.ANALYZER,
                Map.of("tokenizer", "keyword", "char_filter", "alter_lower_a,alter_x_to_y,alter_fold"));
        replayAliasPolicy(policyMgr, "alter_keyword_lower_1", IndexPolicyTypeEnum.ANALYZER,
                Map.of("tokenizer", "keyword", "token_filter", "lowercase"));
        replayAliasPolicy(policyMgr, "alter_keyword_lower_2", IndexPolicyTypeEnum.ANALYZER,
                Map.of("tokenizer", "keyword", "token_filter", "lowercase"));

        expectException("alter table test.sc_fold_alias add index idx_keyword_256(c1) using inverted "
                + "properties(\"analyzer\"=\"alter_keyword_256_analyzer\"), add index idx_keyword_512(c1) "
                + "using inverted properties(\"analyzer\"=\"alter_keyword_512_analyzer\")", "already exists");
        expectException("alter table test.sc_fold_alias add index idx_x_fold(c2) using inverted "
                + "properties(\"analyzer\"=\"alter_x_fold_analyzer\"), add index idx_lower_x_fold(c2) "
                + "using inverted properties(\"analyzer\"=\"alter_lower_x_fold_analyzer\")", "already exists");
        expectException("alter table test.sc_fold_alias add index idx_outer_lower(c1) using inverted "
                + "properties(\"analyzer\"=\"alter_keyword_lower_1\", \"char_filter_type\"=\"char_replace\", "
                + "\"char_filter_pattern\"=\"A\", \"char_filter_replacement\"=\"a\"), "
                + "add index idx_plain_lower(c1) using inverted "
                + "properties(\"analyzer\"=\"alter_keyword_lower_2\")", "already exists");
    }

    @Test
    public void testAddInvertedIndexRejectsBuiltinAnalyzerPipelineAliases() throws Exception {
        createAnalyzerAliasTable("sc_builtin_pipeline_alias");
        IndexPolicyMgr policyMgr = Env.getCurrentEnv().getIndexPolicyMgr();
        replayAliasPolicy(policyMgr, "alter_basic_lower", IndexPolicyTypeEnum.ANALYZER,
                Map.of("tokenizer", "basic", "token_filter", "lowercase"));
        replayAliasPolicy(policyMgr, "alter_icu_lower", IndexPolicyTypeEnum.ANALYZER,
                Map.of("tokenizer", "icu", "token_filter", "lowercase"));
        replayAliasPolicy(policyMgr, "alter_basic_plain", IndexPolicyTypeEnum.ANALYZER,
                Map.of("tokenizer", "basic"));

        expectException("alter table test.sc_builtin_pipeline_alias add index idx_builtin_basic(c1) "
                + "using inverted properties(\"analyzer\"=\"basic\"), add index idx_custom_basic(c1) "
                + "using inverted properties(\"analyzer\"=\"alter_basic_lower\")", "already exists");
        expectException("alter table test.sc_builtin_pipeline_alias add index idx_builtin_icu(c2) "
                + "using inverted properties(\"parser\"=\"icu\"), add index idx_custom_icu(c2) "
                + "using inverted properties(\"analyzer\"=\"alter_icu_lower\")", "already exists");
        expectException("alter table test.sc_builtin_pipeline_alias add index idx_cased_basic(c1) "
                + "using inverted properties(\"analyzer\"=\"basic\", \"lower_case\"=\"false\"), "
                + "add index idx_custom_plain(c1) using inverted "
                + "properties(\"analyzer\"=\"alter_basic_plain\")", "already exists");
        expectException("alter table test.sc_builtin_pipeline_alias add index idx_standard(c2) "
                + "using inverted properties(\"parser\"=\"standard\"), add index idx_unicode(c2) "
                + "using inverted properties(\"parser\"=\"unicode\")", "already exists");
        expectException("alter table test.sc_builtin_pipeline_alias add index idx_analyzer_standard(c1) "
                + "using inverted properties(\"analyzer\"=\"standard\"), add index idx_analyzer_unicode(c1) "
                + "using inverted properties(\"analyzer\"=\"unicode\")", "already exists");
    }

    @Test
    public void testAddInvertedIndexRejectsPinyinSettingsBehindDisabledGates() throws Exception {
        createAnalyzerAliasTable("sc_pinyin_gate_alias");
        IndexPolicyMgr policyMgr = Env.getCurrentEnv().getIndexPolicyMgr();
        replayAliasPolicy(policyMgr, "alter_py_tf_plain", IndexPolicyTypeEnum.TOKEN_FILTER,
                Map.of("type", "pinyin"));
        replayAliasPolicy(policyMgr, "alter_py_tf_ascii_in_joined", IndexPolicyTypeEnum.TOKEN_FILTER,
                Map.of("type", "pinyin", "keep_none_chinese_in_joined_full_pinyin", "true"));
        replayAliasPolicy(policyMgr, "alter_py_tf_separate", IndexPolicyTypeEnum.TOKEN_FILTER,
                Map.of("type", "pinyin", "keep_none_chinese_together", "false"));
        replayAliasPolicy(policyMgr, "alter_py_tf_separate_untokenized", IndexPolicyTypeEnum.TOKEN_FILTER,
                Map.of("type", "pinyin", "keep_none_chinese_together", "false",
                        "none_chinese_pinyin_tokenize", "false"));
        replayAliasPolicy(policyMgr, "alter_py_tk_plain", IndexPolicyTypeEnum.TOKENIZER,
                Map.of("type", "pinyin"));
        replayAliasPolicy(policyMgr, "alter_py_tk_ascii_in_joined", IndexPolicyTypeEnum.TOKENIZER,
                Map.of("type", "pinyin", "keep_none_chinese_in_joined_full_pinyin", "true"));
        replayAliasPolicy(policyMgr, "alter_py_tk_separate", IndexPolicyTypeEnum.TOKENIZER,
                Map.of("type", "pinyin", "keep_none_chinese_together", "false"));
        replayAliasPolicy(policyMgr, "alter_py_tk_separate_untokenized", IndexPolicyTypeEnum.TOKENIZER,
                Map.of("type", "pinyin", "keep_none_chinese_together", "false",
                        "none_chinese_pinyin_tokenize", "false"));
        for (String filter : new String[] {"alter_py_tf_plain", "alter_py_tf_ascii_in_joined",
                "alter_py_tf_separate", "alter_py_tf_separate_untokenized"}) {
            replayAliasPolicy(policyMgr, filter + "_analyzer", IndexPolicyTypeEnum.ANALYZER,
                    Map.of("tokenizer", "keyword", "token_filter", filter));
        }
        for (String tokenizer : new String[] {"alter_py_tk_plain", "alter_py_tk_ascii_in_joined",
                "alter_py_tk_separate", "alter_py_tk_separate_untokenized"}) {
            replayAliasPolicy(policyMgr, tokenizer + "_analyzer", IndexPolicyTypeEnum.ANALYZER,
                    Map.of("tokenizer", tokenizer));
        }

        expectException("alter table test.sc_pinyin_gate_alias add index idx_tf_plain(c1) using inverted "
                + "properties(\"analyzer\"=\"alter_py_tf_plain_analyzer\"), add index idx_tf_ascii(c1) "
                + "using inverted properties(\"analyzer\"=\"alter_py_tf_ascii_in_joined_analyzer\")",
                "already exists");
        expectException("alter table test.sc_pinyin_gate_alias add index idx_tf_separate(c1) using inverted "
                + "properties(\"analyzer\"=\"alter_py_tf_separate_analyzer\"), "
                + "add index idx_tf_separate_untokenized(c1) using inverted "
                + "properties(\"analyzer\"=\"alter_py_tf_separate_untokenized_analyzer\")", "already exists");
        expectException("alter table test.sc_pinyin_gate_alias add index idx_tk_plain(c2) using inverted "
                + "properties(\"analyzer\"=\"alter_py_tk_plain_analyzer\"), add index idx_tk_ascii(c2) "
                + "using inverted properties(\"analyzer\"=\"alter_py_tk_ascii_in_joined_analyzer\")",
                "already exists");
        expectException("alter table test.sc_pinyin_gate_alias add index idx_tk_separate(c2) using inverted "
                + "properties(\"analyzer\"=\"alter_py_tk_separate_analyzer\"), "
                + "add index idx_tk_separate_untokenized(c2) using inverted "
                + "properties(\"analyzer\"=\"alter_py_tk_separate_untokenized_analyzer\")", "already exists");
    }

    @Test
    public void testAddInvertedIndexRejectsFoldAliasesThroughEmptySetNormalizerAndTransparentFilters()
            throws Exception {
        createAnalyzerAliasTable("sc_fold2_alias");
        IndexPolicyMgr policyMgr = Env.getCurrentEnv().getIndexPolicyMgr();
        replayAliasPolicy(policyMgr, "alter_fold2_lower_a", IndexPolicyTypeEnum.CHAR_FILTER,
                Map.of("type", "char_replace", "pattern", "A", "replacement", "a"));
        replayAliasPolicy(policyMgr, "alter_fold2_empty_set", IndexPolicyTypeEnum.CHAR_FILTER,
                Map.of("type", "icu_normalizer", "unicode_set_filter", "[]"));
        replayAliasPolicy(policyMgr, "alter_fold2_empty_only", IndexPolicyTypeEnum.ANALYZER,
                Map.of("tokenizer", "keyword", "char_filter", "alter_fold2_empty_set"));
        replayAliasPolicy(policyMgr, "alter_fold2_lower_empty", IndexPolicyTypeEnum.ANALYZER,
                Map.of("tokenizer", "keyword", "char_filter", "alter_fold2_lower_a,alter_fold2_empty_set"));
        replayAliasPolicy(policyMgr, "alter_fold2_norm_lower_1", IndexPolicyTypeEnum.NORMALIZER,
                Map.of("token_filter", "lowercase"));
        replayAliasPolicy(policyMgr, "alter_fold2_norm_lower_2", IndexPolicyTypeEnum.NORMALIZER,
                Map.of("token_filter", "lowercase"));
        replayAliasPolicy(policyMgr, "alter_fold2_ascii", IndexPolicyTypeEnum.TOKEN_FILTER,
                Map.of("type", "asciifolding"));
        replayAliasPolicy(policyMgr, "alter_fold2_ascii_lower_1", IndexPolicyTypeEnum.ANALYZER,
                Map.of("tokenizer", "keyword", "token_filter", "alter_fold2_ascii,lowercase"));
        replayAliasPolicy(policyMgr, "alter_fold2_ascii_lower_2", IndexPolicyTypeEnum.ANALYZER,
                Map.of("tokenizer", "keyword", "token_filter", "alter_fold2_ascii,lowercase"));

        expectException("alter table test.sc_fold2_alias add index idx_empty_only(c1) using inverted "
                + "properties(\"analyzer\"=\"alter_fold2_empty_only\"), add index idx_lower_empty(c1) "
                + "using inverted properties(\"analyzer\"=\"alter_fold2_lower_empty\")", "already exists");
        expectException("alter table test.sc_fold2_alias add index idx_outer_norm_lower(c1) using inverted "
                + "properties(\"normalizer\"=\"alter_fold2_norm_lower_1\", \"char_filter_type\"=\"char_replace\", "
                + "\"char_filter_pattern\"=\"A\", \"char_filter_replacement\"=\"a\"), "
                + "add index idx_norm_lower(c1) using inverted "
                + "properties(\"normalizer\"=\"alter_fold2_norm_lower_2\")", "already exists");
        expectException("alter table test.sc_fold2_alias add index idx_outer_ascii_lower(c2) using inverted "
                + "properties(\"analyzer\"=\"alter_fold2_ascii_lower_1\", \"char_filter_type\"=\"char_replace\", "
                + "\"char_filter_pattern\"=\"A\", \"char_filter_replacement\"=\"a\"), "
                + "add index idx_ascii_lower(c2) using inverted "
                + "properties(\"analyzer\"=\"alter_fold2_ascii_lower_2\")", "already exists");
    }

    @Test
    public void testAddInvertedIndexRejectsReplacementByteFilteredFoldAndBuiltinNormalizerAliases()
            throws Exception {
        createAnalyzerAliasTable("sc_fold3_alias");
        IndexPolicyMgr policyMgr = Env.getCurrentEnv().getIndexPolicyMgr();
        replayAliasPolicy(policyMgr, "alter_fold3_lower_a", IndexPolicyTypeEnum.CHAR_FILTER,
                Map.of("type", "char_replace", "pattern", "A", "replacement", "a"));
        replayAliasPolicy(policyMgr, "alter_fold3_x_to_upper_a", IndexPolicyTypeEnum.CHAR_FILTER,
                Map.of("type", "char_replace", "pattern", "Ax", "replacement", "A"));
        replayAliasPolicy(policyMgr, "alter_fold3_fold", IndexPolicyTypeEnum.CHAR_FILTER,
                Map.of("type", "icu_normalizer"));
        replayAliasPolicy(policyMgr, "alter_fold3_fold_upper_a", IndexPolicyTypeEnum.CHAR_FILTER,
                Map.of("type", "icu_normalizer", "unicode_set_filter", "[A]"));
        replayAliasPolicy(policyMgr, "alter_fold3_x_upper_fold", IndexPolicyTypeEnum.ANALYZER,
                Map.of("tokenizer", "keyword", "char_filter", "alter_fold3_x_to_upper_a,alter_fold3_fold"));
        replayAliasPolicy(policyMgr, "alter_fold3_lower_x_upper_fold", IndexPolicyTypeEnum.ANALYZER,
                Map.of("tokenizer", "keyword",
                        "char_filter", "alter_fold3_lower_a,alter_fold3_x_to_upper_a,alter_fold3_fold"));
        replayAliasPolicy(policyMgr, "alter_fold3_fold_upper_a_only", IndexPolicyTypeEnum.ANALYZER,
                Map.of("tokenizer", "keyword", "char_filter", "alter_fold3_fold_upper_a"));
        replayAliasPolicy(policyMgr, "alter_fold3_wd_b_digit", IndexPolicyTypeEnum.TOKEN_FILTER,
                Map.of("type", "word_delimiter", "type_table", "[b => DIGIT]"));
        replayAliasPolicy(policyMgr, "alter_fold3_wd_a_lower_b_digit", IndexPolicyTypeEnum.TOKEN_FILTER,
                Map.of("type", "word_delimiter", "type_table", "[a => LOWER],[b => DIGIT]"));
        replayAliasPolicy(policyMgr, "alter_fold3_wd_b_digit_analyzer", IndexPolicyTypeEnum.ANALYZER,
                Map.of("tokenizer", "keyword", "token_filter", "alter_fold3_wd_b_digit"));
        replayAliasPolicy(policyMgr, "alter_fold3_wd_a_lower_b_digit_analyzer", IndexPolicyTypeEnum.ANALYZER,
                Map.of("tokenizer", "keyword", "token_filter", "alter_fold3_wd_a_lower_b_digit"));
        replayAliasPolicy(policyMgr, "alter_fold3_norm_lower", IndexPolicyTypeEnum.NORMALIZER,
                Map.of("token_filter", "lowercase"));

        expectException("alter table test.sc_fold3_alias add index idx_x_upper_fold(c1) using inverted "
                + "properties(\"analyzer\"=\"alter_fold3_x_upper_fold\"), add index idx_lower_x_upper_fold(c1) "
                + "using inverted properties(\"analyzer\"=\"alter_fold3_lower_x_upper_fold\")", "already exists");
        expectException("alter table test.sc_fold3_alias add index idx_outer_fold_upper_a(c2) using inverted "
                + "properties(\"analyzer\"=\"alter_fold3_fold_upper_a_only\", \"char_filter_type\"=\"char_replace\", "
                + "\"char_filter_pattern\"=\"A\", \"char_filter_replacement\"=\"a\"), "
                + "add index idx_fold_upper_a(c2) using inverted "
                + "properties(\"analyzer\"=\"alter_fold3_fold_upper_a_only\")", "already exists");
        expectException("alter table test.sc_fold3_alias add index idx_wd_b_digit(c1) using inverted "
                + "properties(\"analyzer\"=\"alter_fold3_wd_b_digit_analyzer\"), add index idx_wd_a_lower_b_digit(c1) "
                + "using inverted properties(\"analyzer\"=\"alter_fold3_wd_a_lower_b_digit_analyzer\")",
                "already exists");
        expectException("alter table test.sc_fold3_alias add index idx_builtin_lowercase(c2) using inverted "
                + "properties(\"normalizer\"=\"lowercase\"), add index idx_custom_lowercase(c2) using inverted "
                + "properties(\"normalizer\"=\"alter_fold3_norm_lower\")", "already exists");
    }

    @Test
    public void testMixedCaseBuiltinNormalizerIgnoresNormalizedLegacyPolicyInDdl() throws Exception {
        createAnalyzerAliasTable("sc_mixed_lowercase");
        IndexPolicyMgr policyMgr = Env.getCurrentEnv().getIndexPolicyMgr();
        IndexPolicy legacy = replayAliasPolicy(policyMgr, "LOWERCASE", IndexPolicyTypeEnum.NORMALIZER,
                Map.of("token_filter", "asciifolding"));
        try {
            alterTable("alter table test.sc_mixed_lowercase add index idx_mixed(c1) using inverted "
                    + "properties(\"normalizer\"=\"LowerCase\")", connectContext);
            jobSize++;
            waitAlterJobDone(Env.getCurrentEnv().getSchemaChangeHandler().getAlterJobsV2());
            Assertions.assertEquals("lowercase", storedIndexProperty("sc_mixed_lowercase", "idx_mixed", "normalizer"));
            expectException("alter table test.sc_mixed_lowercase add index idx_builtin(c1) using inverted "
                    + "properties(\"normalizer\"=\"lowercase\")", "already exists");

            executeNereidsSql("CREATE TABLE test.sc_mixed_lowercase_create (k INT, c1 VARCHAR(100),\n"
                    + "INDEX idx_mixed(c1) USING INVERTED PROPERTIES('normalizer' = 'LowerCase'))\n"
                    + "DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1\n"
                    + "PROPERTIES ('replication_num' = '1')");
            Assertions.assertEquals("lowercase",
                    storedIndexProperty("sc_mixed_lowercase_create", "idx_mixed", "normalizer"));
        } finally {
            policyMgr.replayDropIndexPolicy(new DropIndexPolicyLog(legacy.getId()));
        }
    }

    @Test
    public void testCanonicalBuiltinAnalyzerIgnoresExactLegacyPolicyInDdl() throws Exception {
        createAnalyzerAliasTable("sc_exact_ik_policy");
        IndexPolicyMgr policyMgr = Env.getCurrentEnv().getIndexPolicyMgr();
        IndexPolicy legacy = replayAliasPolicy(policyMgr, "ik", IndexPolicyTypeEnum.TOKENIZER,
                Map.of("type", "keyword"));
        try {
            alterTable("alter table test.sc_exact_ik_policy add index idx_ik(c1) using inverted "
                    + "properties(\"analyzer\"=\"ik\")", connectContext);
            jobSize++;
            waitAlterJobDone(Env.getCurrentEnv().getSchemaChangeHandler().getAlterJobsV2());
            Assertions.assertEquals("ik", storedIndexProperty("sc_exact_ik_policy", "idx_ik", "analyzer"));

            executeNereidsSql("CREATE TABLE test.sc_exact_ik_policy_create (k INT, c1 VARCHAR(100),\n"
                    + "INDEX idx_ik(c1) USING INVERTED PROPERTIES('analyzer' = 'ik'))\n"
                    + "DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1\n"
                    + "PROPERTIES ('replication_num' = '1')");
            Assertions.assertEquals("ik", storedIndexProperty("sc_exact_ik_policy_create", "idx_ik", "analyzer"));
        } finally {
            policyMgr.replayDropIndexPolicy(new DropIndexPolicyLog(legacy.getId()));
        }
    }

    @Test
    public void testAddInvertedIndexUsesExactLegacyLowercaseNormalizerIdentity() throws Exception {
        createAnalyzerAliasTable("sc_exact_lowercase");
        IndexPolicyMgr policyMgr = Env.getCurrentEnv().getIndexPolicyMgr();
        List<IndexPolicy> replayed = List.of(
                replayAliasPolicy(policyMgr, "lowercase", IndexPolicyTypeEnum.NORMALIZER,
                        Map.of("token_filter", "asciifolding")),
                replayAliasPolicy(policyMgr, "alter_exact_norm_ascii", IndexPolicyTypeEnum.NORMALIZER,
                        Map.of("token_filter", "asciifolding")));
        try {
            expectException("alter table test.sc_exact_lowercase add index idx_legacy_lowercase(c1) "
                    + "using inverted properties(\"normalizer\"=\"lowercase\"), add index idx_ascii(c1) "
                    + "using inverted properties(\"normalizer\"=\"alter_exact_norm_ascii\")", "already exists");
        } finally {
            for (IndexPolicy policy : replayed) {
                policyMgr.replayDropIndexPolicy(new DropIndexPolicyLog(policy.getId()));
            }
        }
    }

    @Test
    public void testMixedCaseNormalizerKeepsBuiltinBindingWhenExactPolicyShadowsIt() throws Exception {
        createAnalyzerAliasTable("sc_shadowed_lowercase");
        IndexPolicyMgr policyMgr = Env.getCurrentEnv().getIndexPolicyMgr();
        List<IndexPolicy> replayed = List.of(
                replayAliasPolicy(policyMgr, "lowercase", IndexPolicyTypeEnum.NORMALIZER,
                        Map.of("token_filter", "asciifolding")),
                replayAliasPolicy(policyMgr, "alter_shadow_norm_lower", IndexPolicyTypeEnum.NORMALIZER,
                        Map.of("token_filter", "lowercase")));
        try {
            alterTable("alter table test.sc_shadowed_lowercase add index idx_mixed(c1) using inverted "
                    + "properties(\"normalizer\"=\"LowerCase\")", connectContext);
            jobSize++;
            waitAlterJobDone(Env.getCurrentEnv().getSchemaChangeHandler().getAlterJobsV2());
            // Canonicalizing to "lowercase" would make BE pick the shadowing policy instead.
            Assertions.assertEquals("LowerCase",
                    storedIndexProperty("sc_shadowed_lowercase", "idx_mixed", "normalizer"));
            expectException("alter table test.sc_shadowed_lowercase add index idx_equivalent(c1) "
                    + "using inverted properties(\"normalizer\"=\"alter_shadow_norm_lower\")", "already exists");

            executeNereidsSql("CREATE TABLE test.sc_shadowed_lowercase_create (k INT, c1 VARCHAR(100),\n"
                    + "INDEX idx_mixed(c1) USING INVERTED PROPERTIES('normalizer' = 'LowerCase'),\n"
                    + "INDEX idx_legacy(c1) USING INVERTED PROPERTIES('normalizer' = 'lowercase'))\n"
                    + "DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1\n"
                    + "PROPERTIES ('replication_num' = '1')");
            Assertions.assertEquals("LowerCase",
                    storedIndexProperty("sc_shadowed_lowercase_create", "idx_mixed", "normalizer"));
            Assertions.assertEquals("lowercase",
                    storedIndexProperty("sc_shadowed_lowercase_create", "idx_legacy", "normalizer"));
        } finally {
            for (IndexPolicy policy : replayed) {
                policyMgr.replayDropIndexPolicy(new DropIndexPolicyLog(policy.getId()));
            }
        }
    }

    @Test
    public void testNormalizerNamedAfterBuiltinAnalyzerIsRejectedInDdl() throws Exception {
        createAnalyzerAliasTable("sc_unreachable_normalizer");
        IndexPolicyMgr policyMgr = Env.getCurrentEnv().getIndexPolicyMgr();
        List<IndexPolicy> replayed = List.of(
                replayAliasPolicy(policyMgr, "ik", IndexPolicyTypeEnum.NORMALIZER,
                        Map.of("token_filter", "asciifolding")),
                replayAliasPolicy(policyMgr, "alter_unreachable_norm_ascii", IndexPolicyTypeEnum.NORMALIZER,
                        Map.of("token_filter", "asciifolding")));
        try {
            expectException("alter table test.sc_unreachable_normalizer add index idx_ik(c1) using inverted "
                    + "properties(\"normalizer\"=\"ik\")", "built-in analyzer");
            Exception createError = Assertions.assertThrows(Exception.class,
                    () -> executeNereidsSql("CREATE TABLE test.sc_unreachable_normalizer_create "
                            + "(k INT, c1 VARCHAR(100),\n"
                            + "INDEX idx_ik(c1) USING INVERTED PROPERTIES('normalizer' = 'ik'))\n"
                            + "DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1\n"
                            + "PROPERTIES ('replication_num' = '1')"));
            Assertions.assertTrue(createError.getMessage().contains("built-in analyzer"), createError.getMessage());

            alterTable("alter table test.sc_unreachable_normalizer add index idx_ascii(c1) using inverted "
                    + "properties(\"normalizer\"=\"alter_unreachable_norm_ascii\")", connectContext);
            jobSize++;
            waitAlterJobDone(Env.getCurrentEnv().getSchemaChangeHandler().getAlterJobsV2());
            Assertions.assertEquals("alter_unreachable_norm_ascii",
                    storedIndexProperty("sc_unreachable_normalizer", "idx_ascii", "normalizer"));

            executeNereidsSql("CREATE TABLE test.sc_unreachable_normalizer_create (k INT, c1 VARCHAR(100),\n"
                    + "INDEX idx_ascii(c1) USING INVERTED "
                    + "PROPERTIES('normalizer' = 'alter_unreachable_norm_ascii'))\n"
                    + "DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1\n"
                    + "PROPERTIES ('replication_num' = '1')");
            Assertions.assertEquals("alter_unreachable_norm_ascii",
                    storedIndexProperty("sc_unreachable_normalizer_create", "idx_ascii", "normalizer"));
        } finally {
            for (IndexPolicy policy : replayed) {
                policyMgr.replayDropIndexPolicy(new DropIndexPolicyLog(policy.getId()));
            }
        }
    }

    @Test
    public void testAddInvertedIndexRejectsRedundantTokenCharAndReverseCaseAliases() throws Exception {
        createAnalyzerAliasTable("sc_fold4_alias");
        IndexPolicyMgr policyMgr = Env.getCurrentEnv().getIndexPolicyMgr();
        List<IndexPolicy> replayed = Lists.newArrayList(
                replayAliasPolicy(policyMgr, "alter_fold4_lower_a", IndexPolicyTypeEnum.CHAR_FILTER,
                        Map.of("type", "char_replace", "pattern", "A", "replacement", "a")),
                replayAliasPolicy(policyMgr, "alter_fold4_upper_a", IndexPolicyTypeEnum.CHAR_FILTER,
                        Map.of("type", "char_replace", "pattern", "a", "replacement", "A")),
                replayAliasPolicy(policyMgr, "alter_fold4_ngram_letter", IndexPolicyTypeEnum.TOKENIZER,
                        Map.of("type", "ngram", "token_chars", "letter")),
                replayAliasPolicy(policyMgr, "alter_fold4_ngram_letter_a", IndexPolicyTypeEnum.TOKENIZER,
                        Map.of("type", "ngram", "token_chars", "letter,custom", "custom_token_chars", "A")),
                replayAliasPolicy(policyMgr, "alter_fold4_group_letter", IndexPolicyTypeEnum.TOKENIZER,
                        Map.of("type", "char_group", "tokenize_on_chars", "[letter]")),
                replayAliasPolicy(policyMgr, "alter_fold4_group_letter_a", IndexPolicyTypeEnum.TOKENIZER,
                        Map.of("type", "char_group", "tokenize_on_chars", "[letter],[A]")));
        String[][] analyzers = {
                {"alter_fold4_ngram_plain", "alter_fold4_ngram_letter", "alter_fold4_lower_a"},
                {"alter_fold4_ngram_custom_a", "alter_fold4_ngram_letter_a", "alter_fold4_lower_a"},
                {"alter_fold4_group_plain", "alter_fold4_group_letter", "alter_fold4_lower_a"},
                {"alter_fold4_group_literal_a", "alter_fold4_group_letter_a", "alter_fold4_lower_a"},
                {"alter_fold4_keyword_lower", "keyword", null},
                {"alter_fold4_upper_keyword_lower", "keyword", "alter_fold4_upper_a"}};
        for (String[] analyzer : analyzers) {
            Map<String, String> properties = Maps.newHashMap(
                    Map.of("tokenizer", analyzer[1], "token_filter", "lowercase"));
            if (analyzer[2] != null) {
                properties.put("char_filter", analyzer[2]);
            }
            replayed.add(replayAliasPolicy(policyMgr, analyzer[0], IndexPolicyTypeEnum.ANALYZER, properties));
        }
        try {
            Assertions.assertAll(
                    () -> expectException("alter table test.sc_fold4_alias add index idx_ngram_plain(c1) "
                            + "using inverted properties(\"analyzer\"=\"alter_fold4_ngram_plain\"), "
                            + "add index idx_ngram_custom_a(c1) "
                            + "using inverted properties(\"analyzer\"=\"alter_fold4_ngram_custom_a\")",
                            "already exists"),
                    () -> expectException("alter table test.sc_fold4_alias add index idx_group_plain(c2) "
                            + "using inverted properties(\"analyzer\"=\"alter_fold4_group_plain\"), "
                            + "add index idx_group_literal_a(c2) "
                            + "using inverted properties(\"analyzer\"=\"alter_fold4_group_literal_a\")",
                            "already exists"),
                    () -> expectException("alter table test.sc_fold4_alias add index idx_keyword_lower(c2) "
                            + "using inverted properties(\"analyzer\"=\"alter_fold4_keyword_lower\"), "
                            + "add index idx_upper_keyword_lower(c2) "
                            + "using inverted properties(\"analyzer\"=\"alter_fold4_upper_keyword_lower\")",
                            "already exists"));
        } finally {
            for (IndexPolicy policy : replayed) {
                policyMgr.replayDropIndexPolicy(new DropIndexPolicyLog(policy.getId()));
            }
        }
    }

    @Test
    public void testAddInvertedIndexRejectsAdjacentDuplicateIdempotentFilterAliases() throws Exception {
        createAnalyzerAliasTable("sc_dup_filter_alias");
        IndexPolicyMgr policyMgr = Env.getCurrentEnv().getIndexPolicyMgr();
        List<IndexPolicy> replayed = Lists.newArrayList(
                replayAliasPolicy(policyMgr, "alter_dup_dash", IndexPolicyTypeEnum.CHAR_FILTER,
                        Map.of("type", "char_replace", "pattern", "-", "replacement", " ")),
                replayAliasPolicy(policyMgr, "alter_dup_icu_once", IndexPolicyTypeEnum.ANALYZER,
                        Map.of("tokenizer", "keyword", "token_filter", "icu_normalizer")),
                replayAliasPolicy(policyMgr, "alter_dup_icu_twice", IndexPolicyTypeEnum.ANALYZER,
                        Map.of("tokenizer", "keyword", "token_filter", "icu_normalizer,icu_normalizer")),
                replayAliasPolicy(policyMgr, "alter_dup_dash_once", IndexPolicyTypeEnum.ANALYZER,
                        Map.of("tokenizer", "keyword", "char_filter", "alter_dup_dash")),
                replayAliasPolicy(policyMgr, "alter_dup_dash_twice", IndexPolicyTypeEnum.ANALYZER,
                        Map.of("tokenizer", "keyword", "char_filter", "alter_dup_dash,alter_dup_dash")));
        try {
            Assertions.assertAll(
                    () -> expectException("alter table test.sc_dup_filter_alias add index idx_icu_once(c1) "
                            + "using inverted properties(\"analyzer\"=\"alter_dup_icu_once\"), "
                            + "add index idx_icu_twice(c1) "
                            + "using inverted properties(\"analyzer\"=\"alter_dup_icu_twice\")",
                            "already exists"),
                    () -> expectException("alter table test.sc_dup_filter_alias add index idx_dash_once(c2) "
                            + "using inverted properties(\"analyzer\"=\"alter_dup_dash_once\"), "
                            + "add index idx_dash_twice(c2) "
                            + "using inverted properties(\"analyzer\"=\"alter_dup_dash_twice\")",
                            "already exists"));
        } finally {
            for (IndexPolicy policy : replayed) {
                policyMgr.replayDropIndexPolicy(new DropIndexPolicyLog(policy.getId()));
            }
        }
    }

    private static String storedIndexProperty(String tableName, String indexName, String key) throws Exception {
        OlapTable tbl = (OlapTable) Env.getCurrentInternalCatalog().getDbOrMetaException("test")
                .getTableOrMetaException(tableName, Table.TableType.OLAP);
        tbl.readLock();
        try {
            return tbl.getIndexes().stream()
                    .filter(index -> index.getIndexName().equals(indexName))
                    .findFirst()
                    .orElseThrow()
                    .getProperties()
                    .get(key);
        } finally {
            tbl.readUnlock();
        }
    }

    private void createAnalyzerAliasTable(String tableName) throws Exception {
        createTable("CREATE TABLE IF NOT EXISTS test." + tableName
                + " (k INT, c1 VARCHAR(100), c2 VARCHAR(100))\n"
                + "DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1\n"
                + "PROPERTIES ('replication_num' = '1', 'light_schema_change' = 'true');");
    }

    private static IndexPolicy replayAliasPolicy(IndexPolicyMgr policyMgr, String name, IndexPolicyTypeEnum type,
            Map<String, String> properties) {
        IndexPolicy policy = new IndexPolicy(Env.getCurrentEnv().getNextId(), name, type, properties);
        policyMgr.replayCreateIndexPolicy(policy);
        return policy;
    }

    private void alterTable(String sql, ConnectContext connectContext) throws Exception {
        NereidsParser nereidsParser = new NereidsParser();
        LogicalPlan parsed = nereidsParser.parseSingle(sql);
        StmtExecutor stmtExecutor = new StmtExecutor(connectContext, sql);
        connectContext.setStatementContext(new StatementContext());
        if (parsed instanceof AlterTableCommand) {
            ((AlterTableCommand) parsed).run(connectContext, stmtExecutor);
        }
    }

    @Test
    public void testDupAddOrDropNgramBfIndex() throws Exception {
        LOG.info("dbName: {}", Env.getCurrentInternalCatalog().getDbNames());

        Database db = Env.getCurrentInternalCatalog().getDbOrMetaException("test");
        OlapTable tbl = (OlapTable) db.getTableOrMetaException("sc_dup", Table.TableType.OLAP);
        tbl.readLock();
        try {
            Assertions.assertNotNull(tbl);
            Assertions.assertEquals("Doris", tbl.getEngine());
            Assertions.assertEquals(0, tbl.getIndexes().size());
        } finally {
            tbl.readUnlock();
        }
        String addNgramBfIndexStmtStr = "ALTER TABLE test.sc_dup "
                + "ADD INDEX idx_error_msg(error_msg) USING NGRAM_BF "
                + "PROPERTIES(\"gram_size\"=\"2\", \"bf_size\"=\"256\")";
        alterTable(addNgramBfIndexStmtStr, connectContext);

        jobSize++;
        Map<Long, AlterJobV2> alterJobs = Env.getCurrentEnv().getSchemaChangeHandler().getAlterJobsV2();
        LOG.info("alterJobs:{}", alterJobs);
        Assertions.assertEquals(jobSize, alterJobs.size());

        waitAlterJobDone(alterJobs);

        tbl.readLock();
        try {
            Assertions.assertEquals(1, tbl.getIndexes().size());
            String baseIndexName = tbl.getIndexNameById(tbl.getBaseIndexId());
            Assertions.assertEquals(baseIndexName, tbl.getName());
            MaterializedIndexMeta indexMeta = tbl.getIndexMetaByIndexId(tbl.getBaseIndexId());
            Assertions.assertNotNull(indexMeta);

            Assertions.assertEquals("idx_error_msg", tbl.getIndexes().get(0).getIndexName());
            Assertions.assertEquals(IndexType.NGRAM_BF, tbl.getIndexes().get(0).getIndexType());
            Map<String, String> props = tbl.getIndexes().get(0).getProperties();
            Assertions.assertEquals("2", props.get("gram_size"));
            Assertions.assertEquals("256", props.get("bf_size"));
            Index index = tbl.getIndexes().get(0);
            LOG.warn("index:{}", index.toString());
            Assertions.assertEquals(IndexType.NGRAM_BF, index.getIndexType());
            Assertions.assertTrue(index.toString().contains("USING NGRAM_BF"));
        } finally {
            tbl.readUnlock();
        }

        String dropNgramBfIndexStmtStr = "ALTER TABLE test.sc_dup DROP INDEX idx_error_msg";
        alterTable(dropNgramBfIndexStmtStr, connectContext);
        jobSize++;
        Assertions.assertEquals(jobSize, alterJobs.size());
        waitAlterJobDone(alterJobs);

        tbl.readLock();
        try {
            Assertions.assertEquals(0, tbl.getIndexes().size());
            String baseIndexName = tbl.getIndexNameById(tbl.getBaseIndexId());
            Assertions.assertEquals(baseIndexName, tbl.getName());
            MaterializedIndexMeta indexMeta = tbl.getIndexMetaByIndexId(tbl.getBaseIndexId());
            Assertions.assertNotNull(indexMeta);
        } finally {
            tbl.readUnlock();
        }
    }

    @Test
    public void testLocalBfIndexDropUsesHeavySchemaChange() throws Exception {
        String tableName = "sc_bf_drop_heavy";
        dropTable("test." + tableName, false);
        createTable("CREATE TABLE test." + tableName + " (\n"
                + "k1 INT,\n"
                + "v1 STRING\n"
                + ") ENGINE=OLAP\n"
                + "DUPLICATE KEY(k1)\n"
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                + "PROPERTIES ('replication_num' = '1', 'light_schema_change' = 'true');");

        Database db = Env.getCurrentInternalCatalog().getDbOrMetaException("test");
        OlapTable table = (OlapTable) db.getTableOrMetaException(tableName, Table.TableType.OLAP);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        int jobsBefore = schemaChangeHandler.getAlterJobsV2().size();
        List<Long> jobIdsBefore = Lists.newArrayList(schemaChangeHandler.getAlterJobsV2().keySet());
        connectContext.getSessionVariable().setEnableAddIndexForNewData(true);
        try {
            alterTable("ALTER TABLE test." + tableName + " ADD INDEX idx_v1(v1) USING BLOOMFILTER",
                    connectContext);
            Assertions.assertEquals(OlapTable.OlapTableState.NORMAL, table.getState());

            alterTable("ALTER TABLE test." + tableName + " DROP INDEX idx_v1", connectContext);

            Assertions.assertEquals(OlapTable.OlapTableState.SCHEMA_CHANGE, table.getState());
            Assertions.assertEquals(jobsBefore + 2, schemaChangeHandler.getAlterJobsV2().size());
        } finally {
            connectContext.getSessionVariable().setEnableAddIndexForNewData(false);
            schemaChangeHandler.getAlterJobsV2().keySet().retainAll(jobIdsBefore);
        }
    }

    @Test
    public void testAddOrDropSequenceMap() throws Exception {
        LOG.info("dbName: {}", Env.getCurrentInternalCatalog().getDbNames());

        Database db = Env.getCurrentInternalCatalog().getDbOrMetaException("test");
        OlapTable tbl = (OlapTable) db.getTableOrMetaException("sc_seq_map", Table.TableType.OLAP);
        tbl.readLock();
        try {
            Assertions.assertNotNull(tbl);
            Assertions.assertEquals("Doris", tbl.getEngine());
            Assertions.assertEquals(0, tbl.getIndexes().size());
        } finally {
            tbl.readUnlock();
        }

        // test should contain PROPERTIES_SEQUENCE_MAPPING properties
        String addColumn = "ALTER TABLE test.sc_seq_map add column s2 bigint";
        try {
            alterTable(addColumn, connectContext);
            Assertions.fail("Expected DdlException was not thrown");
        } catch (Exception e) {
            Assertions.assertNotNull(e.getMessage());
        }

        // test value column cannot overlap
        addColumn = "ALTER TABLE test.sc_seq_map add column (s2 bigint, s3 bigint, f varchar) "
                + "PROPERTIES ('sequence_mapping.s2' = 'f', 'sequence_mapping.s3' = 'f')";
        try {
            alterTable(addColumn, connectContext);
            Assertions.fail("Expected DdlException was not thrown");
        } catch (Exception e) {
            Assertions.assertNotNull(e.getMessage());
        }

        // test sequence column not exists
        addColumn = "ALTER TABLE test.sc_seq_map add column (s2 bigint, f varchar) "
                + "PROPERTIES ('sequence_mapping.s3' = 'f')";
        try {
            alterTable(addColumn, connectContext);
            Assertions.fail("Expected DdlException was not thrown");
        } catch (Exception e) {
            Assertions.assertNotNull(e.getMessage());
        }

        // test uses key column as sequence column
        addColumn = "ALTER TABLE test.sc_seq_map add column (s2 bigint, f varchar) "
                + "PROPERTIES ('sequence_mapping.k1' = 'f')";
        try {
            alterTable(addColumn, connectContext);
            Assertions.fail("Expected DdlException was not thrown");
        } catch (Exception e) {
            Assertions.assertNotNull(e.getMessage());
        }

        // test value column not exists
        addColumn = "ALTER TABLE test.sc_seq_map add column (s2 bigint, f varchar) "
                + "PROPERTIES ('sequence_mapping.s2' = 'h')";
        try {
            alterTable(addColumn, connectContext);
            Assertions.fail("Expected DdlException was not thrown");
        } catch (Exception e) {
            Assertions.assertNotNull(e.getMessage());
        }

        // test mapping column cannot be sequence column of mapping
        addColumn = "ALTER TABLE test.sc_seq_map add column (s2 bigint, f varchar) "
                + "PROPERTIES ('sequence_mapping.s2' = 's1,f')";
        try {
            alterTable(addColumn, connectContext);
            Assertions.fail("Expected DdlException was not thrown");
        } catch (Exception e) {
            Assertions.assertNotNull(e.getMessage());
        }

        // test value column already exists in other sequence groups
        addColumn = "ALTER TABLE test.sc_seq_map add column (s2 bigint, f varchar) "
                + "PROPERTIES ('sequence_mapping.s2' = 'c,f')";
        try {
            alterTable(addColumn, connectContext);
            Assertions.fail("Expected DdlException was not thrown");
        } catch (Exception e) {
            Assertions.assertNotNull(e.getMessage());
        }

        // test value column cannot be key column
        addColumn = "ALTER TABLE test.sc_seq_map add column (s2 bigint, f varchar) "
                + "PROPERTIES ('sequence_mapping.s2' = 'k1,f')";
        try {
            alterTable(addColumn, connectContext);
            Assertions.fail("Expected DdlException was not thrown");
        } catch (Exception e) {
            Assertions.assertNotNull(e.getMessage());
        }

        // test add column should be used as sequence column or value column
        addColumn = "ALTER TABLE test.sc_seq_map add column (s2 bigint, f varchar, e varchar) "
                + "PROPERTIES ('sequence_mapping.s2' = 'f')";
        try {
            alterTable(addColumn, connectContext);
            Assertions.fail("Expected DdlException was not thrown");
        } catch (Exception e) {
            Assertions.assertNotNull(e.getMessage());
        }

        // test sequence column data type
        addColumn = "ALTER TABLE test.sc_seq_map add column (s2 varchar, f varchar) "
                + "PROPERTIES ('sequence_mapping.s2' = 'f')";
        try {
            alterTable(addColumn, connectContext);
            Assertions.fail("Expected DdlException was not thrown");
        } catch (Exception e) {
            Assertions.assertNotNull(e.getMessage());
        }

        // test add ok
        addColumn = "ALTER TABLE test.sc_seq_map add column (s2 bigint, f varchar) "
                + "PROPERTIES ('sequence_mapping.s2' = 'f')";
        try {
            alterTable(addColumn, connectContext);
            jobSize++;
        } catch (Exception e) {
            Assertions.fail("DdlException should not thrown");
        }

        Map<Long, AlterJobV2> alterJobs = Env.getCurrentEnv().getSchemaChangeHandler().getAlterJobsV2();
        waitAlterJobDone(alterJobs);

        // test cannot drop column of none-empty sequence mapping key column
        String dropColumn = "ALTER TABLE test.sc_seq_map drop column s1";
        try {
            alterTable(dropColumn, connectContext);
            Assertions.fail("Expected DdlException was not thrown");
        } catch (Exception e) {
            Assertions.assertNotNull(e.getMessage());
        }

        // test drop ok
        dropColumn = "ALTER TABLE test.sc_seq_map drop column c";
        try {
            alterTable(dropColumn, connectContext);
            jobSize++;
        } catch (Exception e) {
            Assertions.fail("DdlException should not thrown");
        }
        alterJobs = Env.getCurrentEnv().getSchemaChangeHandler().getAlterJobsV2();
        waitAlterJobDone(alterJobs);
    }

    @Test
    public void testRejectAddSequenceMappingForRowTtl() throws Exception {
        createTable("CREATE TABLE test.sc_row_ttl_sequence_mapping ("
                + "k BIGINT, event_time DATETIMEV2(6), v VARCHAR(20)) "
                + "UNIQUE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 "
                + "PROPERTIES ('replication_num' = '1', 'light_schema_change' = 'true', "
                + "'enable_unique_key_merge_on_write' = 'false', 'function_column.enable_row_ttl' = 'true', "
                + "'function_column.ttl_col' = 'event_time', 'function_column.ttl' = '1 day', "
                + "'function_column.ttl_time_zone' = '+08:00')");

        Exception exception = Assertions.assertThrows(Exception.class,
                () -> alterTable("ALTER TABLE test.sc_row_ttl_sequence_mapping "
                        + "ADD COLUMN (sequence_time BIGINT, extra VARCHAR(20)) "
                        + "PROPERTIES ('sequence_mapping.sequence_time' = 'extra')",
                        connectContext));
        Assertions.assertTrue(exception.getMessage()
                .contains(PropertyAnalyzer.ROW_TTL_SEQUENCE_COLUMN_CONFLICT));
    }

}
