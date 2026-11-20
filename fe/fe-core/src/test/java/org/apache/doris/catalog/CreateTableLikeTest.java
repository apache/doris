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

package org.apache.doris.catalog;

import org.apache.doris.analysis.ExprToSqlVisitor;
import org.apache.doris.analysis.ToSqlParams;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.ExceptionChecker;
import org.apache.doris.common.FeConstants;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.trees.plans.commands.CreateTableCommand;
import org.apache.doris.nereids.trees.plans.commands.CreateTableLikeCommand;
import org.apache.doris.nereids.trees.plans.commands.info.GeneratedColumnDesc;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.SqlModeHelper;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.utframe.TestWithFeService;

import com.google.common.collect.Lists;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;

/**
 * @author wangcong
 * @version 1.0
 * @date 2020/10/7 12:31 下午
 */
public class CreateTableLikeTest extends TestWithFeService {

    @Override
    protected void beforeCreatingConnectContext() throws Exception {
        FeConstants.runningUnitTest = true;
    }

    @Override
    protected void runBeforeAll() throws Exception {
        createDatabase("test");
        createDatabase("test2");
    }

    @Test
    public void testCopyAggStateResultType() throws Exception {
        SessionVariable session = connectContext.getSessionVariable();
        boolean enableAggState = session.enableAggState;
        boolean enableDecimal256 = session.enableDecimal256;
        try {
            session.enableAggState = true;
            Database db = Env.getCurrentInternalCatalog().getDbOrDdlException("test");
            for (boolean wide : new boolean[] {false, true}) {
                session.enableDecimal256 = wide;
                String sourceName = "like_state_src_" + wide;
                String targetName = "like_state_dst_" + wide;
                createTable("create table test." + sourceName + " (k int, s agg_state<sum(decimal(18,2))> generic) "
                        + "aggregate key(k) distributed by hash(k) buckets 1 properties('replication_num'='1')");
                session.enableDecimal256 = !wide;
                createTableLike("create table test." + targetName + " like test." + sourceName);
                AggStateType target = (AggStateType) db.getTableOrDdlException(targetName).getColumn("s").getType();
                Assertions.assertEquals(ScalarType.createDecimalV3Type(wide ? 76 : 38, 2), target.getResultType());
            }

            Column source = db.getTableOrDdlException("like_state_src_false").getColumn("s");
            AggStateType saved = (AggStateType) source.getType();
            source.setType(new AggStateType(saved.getFunctionName(), saved.getResultIsNullable(),
                    saved.getSubTypes(), saved.getSubTypeNullables()));
            session.enableDecimal256 = true;
            createTableLike("create table test.like_state_from_legacy like test.like_state_src_false");
            AggStateType target = (AggStateType) db.getTableOrDdlException("like_state_from_legacy")
                    .getColumn("s").getType();
            Assertions.assertEquals(ScalarType.createDecimalV3Type(38, 2), target.getResultType());
            Assertions.assertNull(((AggStateType) source.getType()).getResultType());
        } finally {
            session.enableAggState = enableAggState;
            session.enableDecimal256 = enableDecimal256;
        }
    }

    @Test
    public void testGeneratedColumnSessionVariables() throws Exception {
        SessionVariable original = connectContext.getSessionVariable();
        boolean originalDecimal256 = original.enableDecimal256;
        try {
            for (boolean decimal256 : new boolean[] {true, false}) {
                String sourceName = "generated_session_src_" + decimal256;
                String targetName = "generated_session_dst_" + decimal256;
                original.enableDecimal256 = decimal256;
                createTable("CREATE TABLE test." + sourceName + " ("
                        + "a DECIMAL(20,5), b DECIMAL(21,6), "
                        + "c DECIMAL(38,11) GENERATED ALWAYS AS (a * b) NOT NULL) "
                        + "DISTRIBUTED BY HASH(a) BUCKETS 1 PROPERTIES(\"replication_num\"=\"1\")");
                original.enableDecimal256 = !decimal256;
                createTableLike("CREATE TABLE test." + targetName + " LIKE test." + sourceName);

                Database db = Env.getCurrentInternalCatalog().getDbOrDdlException("test");
                Column source = db.getTableOrDdlException(sourceName).getColumn("c");
                Column target = db.getTableOrDdlException(targetName).getColumn("c");
                Assertions.assertEquals(source.getSessionVariables(), target.getSessionVariables());
                Assertions.assertEquals(source.getGeneratedColumnInfo().getExpr().getType(),
                        target.getGeneratedColumnInfo().getExpr().getType());
                Assertions.assertEquals(source.getGeneratedColumnInfo().getExpr()
                                .accept(ExprToSqlVisitor.INSTANCE, ToSqlParams.WITHOUT_TABLE),
                        target.getGeneratedColumnInfo().getExpr()
                                .accept(ExprToSqlVisitor.INSTANCE, ToSqlParams.WITHOUT_TABLE));
                Assertions.assertSame(original, connectContext.getSessionVariable());
                Assertions.assertEquals(!decimal256, original.enableDecimal256);
            }
        } finally {
            original.enableDecimal256 = originalDecimal256;
        }
    }

    @Test
    public void testGeneratedColumnLikeBackslashModes() throws Exception {
        SessionVariable original = connectContext.getSessionVariable();
        long originalSqlMode = original.getSqlMode();
        try {
            for (boolean noBackslashEscapes : new boolean[] {true, false}) {
                String sourceName = "generated_backslash_src_" + noBackslashEscapes;
                long sourceMode = noBackslashEscapes ? SqlModeHelper.MODE_NO_BACKSLASH_ESCAPES : 0;
                long callerMode = noBackslashEscapes ? 0 : SqlModeHelper.MODE_NO_BACKSLASH_ESCAPES;
                String expression = noBackslashEscapes ? "concat(a, 'C:\\')" : "concat(a, 'C:\\\\')";
                original.setSqlMode(sourceMode);
                createTable("CREATE TABLE test." + sourceName + " ("
                        + "a VARCHAR(10), c VARCHAR(30) AS (" + expression + "), "
                        + "d VARCHAR(40) AS (concat(c, 'x'))) "
                        + "DISTRIBUTED BY HASH(a) BUCKETS 1 PROPERTIES(\"replication_num\"=\"1\")");
                Database db = Env.getCurrentInternalCatalog().getDbOrDdlException("test");
                Table source = db.getTableOrDdlException(sourceName);
                String sourceDdl = getCreateTableStmt(source);
                original.setSqlMode(callerMode);
                String previousName = sourceName;
                for (int copy = 0; copy < 2; copy++) {
                    String targetName = sourceName + "_copy_" + copy;
                    createTableLike("CREATE TABLE test." + targetName + " LIKE test." + previousName);
                    Table target = db.getTableOrDdlException(targetName);
                    for (String columnName : new String[] {"c", "d"}) {
                        Column sourceColumn = source.getColumn(columnName);
                        Column targetColumn = target.getColumn(columnName);
                        Assertions.assertEquals(sourceColumn.getSessionVariables(), targetColumn.getSessionVariables());
                        Assertions.assertEquals(sourceColumn.getGeneratedColumnInfo().getExprSql(),
                                targetColumn.getGeneratedColumnInfo().getExprSql());
                        Assertions.assertEquals(sourceColumn.getGeneratedColumnInfo().getExpr()
                                        .accept(ExprToSqlVisitor.INSTANCE, ToSqlParams.WITHOUT_TABLE),
                                targetColumn.getGeneratedColumnInfo().getExpr()
                                        .accept(ExprToSqlVisitor.INSTANCE, ToSqlParams.WITHOUT_TABLE));
                    }
                    Assertions.assertSame(original, connectContext.getSessionVariable());
                    Assertions.assertEquals(callerMode, original.getSqlMode());
                    Assertions.assertEquals(sourceDdl, getCreateTableStmt(source));
                    Assertions.assertEquals(sourceDdl.replace(sourceName, targetName), getCreateTableStmt(target));
                    previousName = targetName;
                }
            }
        } finally {
            original.setSqlMode(originalSqlMode);
        }
    }

    @Test
    public void testDeferredGeneratedColumnRestoresSessionOnFailure() throws Exception {
        SessionVariable original = connectContext.getSessionVariable();
        long originalSqlMode = original.getSqlMode();
        try {
            original.setSqlMode(SqlModeHelper.MODE_NO_BACKSLASH_ESCAPES);
            GeneratedColumnDesc desc = new GeneratedColumnDesc("missing_generated_function(a, 'C:\\')");
            desc.setSessionVariables(original.getAffectQueryResultInPlanVariables());
            original.setSqlMode(0);
            String sql = "CREATE TABLE test.generated_deferred_failure (a VARCHAR(10), c VARCHAR(30) AS (NULL)) "
                    + "DISTRIBUTED BY HASH(a) BUCKETS 1 PROPERTIES(\"replication_num\"=\"1\")";
            CreateTableCommand command = (CreateTableCommand) new NereidsParser().parseSingle(sql);
            command.getCreateTableInfo().getColumnDefinitions().get(1).setGeneratedColumnDesc(desc);
            Exception failure = Assertions.assertThrows(Exception.class,
                    () -> command.run(connectContext, new StmtExecutor(connectContext, sql)));
            Assertions.assertTrue(failure.getMessage().contains("missing_generated_function"));
            Assertions.assertSame(original, connectContext.getSessionVariable());
            Assertions.assertEquals(0, original.getSqlMode());
            Assertions.assertNull(Env.getCurrentInternalCatalog().getDbOrDdlException("test")
                    .getTableNullable("generated_deferred_failure"));
        } finally {
            original.setSqlMode(originalSqlMode);
        }
    }

    @Test
    public void testVariantTypeIgnoresSessionDefaults() throws Exception {
        SessionVariable sessionVariable = connectContext.getSessionVariable();
        boolean originalEnableDebugPoints = Config.enable_debug_points;
        boolean originalDocMode = sessionVariable.defaultVariantEnableDocMode;
        boolean originalNestedGroup = sessionVariable.defaultVariantEnableNestedGroup;
        try {
            Config.enable_debug_points = false;
            createTable("CREATE TABLE test.variant_like_src (id INT, "
                    + "v VARIANT<'a.b':INT, PROPERTIES(\"variant_max_subcolumns_count\"=\"3\")>, "
                    + "z VARIANT<PROPERTIES(\"variant_max_subcolumns_count\"=\"0\")>, "
                    + "d VARIANT<PROPERTIES(\"variant_enable_doc_mode\"=\"true\")>, "
                    + "n VARIANT<PROPERTIES(\"variant_enable_nested_group\"=\"true\")>) "
                    + "DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES(\"replication_num\"=\"1\")");
            Database db = Env.getCurrentInternalCatalog().getDbOrDdlException("test");
            Table source = db.getTableOrDdlException("variant_like_src");
            String sourceDdl = getCreateTableStmt(source);
            // CREATE TABLE LIKE parses the DDL of the source, which prints neither a disabled doc mode nor a
            // disabled nested group. Without debug points the session variables do not fill them in.
            for (boolean docMode : new boolean[] {true, false}) {
                sessionVariable.defaultVariantEnableDocMode = docMode;
                sessionVariable.defaultVariantEnableNestedGroup = !docMode;
                String targetName = docMode ? "variant_like_doc_mode" : "variant_like_nested_group";
                createTableLike("CREATE TABLE test." + targetName + " LIKE test.variant_like_src");
                Table target = db.getTableOrDdlException(targetName);
                for (String columnName : new String[] {"v", "z", "d", "n"}) {
                    Assertions.assertEquals(source.getColumn(columnName).getType(),
                            target.getColumn(columnName).getType());
                }
                Assertions.assertEquals(sourceDdl.replace("variant_like_src", targetName), getCreateTableStmt(target));
            }
        } finally {
            Config.enable_debug_points = originalEnableDebugPoints;
            sessionVariable.defaultVariantEnableDocMode = originalDocMode;
            sessionVariable.defaultVariantEnableNestedGroup = originalNestedGroup;
        }
    }

    @Test
    public void nestedCreateTableLikePreservesCallersSkipAuth() throws Exception {
        createTable("CREATE TABLE test.skip_auth_source (k INT) DISTRIBUTED BY HASH(k) BUCKETS 1 "
                + "PROPERTIES ('replication_num' = '1')");
        boolean previous = connectContext.isSkipAuth();
        try {
            connectContext.setSkipAuth(true);
            createTableLike("CREATE TABLE test.skip_auth_copy LIKE test.skip_auth_source");
            Assertions.assertTrue(connectContext.isSkipAuth());
        } finally {
            connectContext.setSkipAuth(previous);
        }
    }

    private void createTableLike(String sql) throws Exception {
        NereidsParser nereidsParser = new NereidsParser();
        CreateTableLikeCommand command = (CreateTableLikeCommand) nereidsParser.parseSingle(sql);
        command.run(connectContext, new StmtExecutor(connectContext, sql));
    }

    private static String getCreateTableStmt(Table table) {
        List<String> createTableStmt = Lists.newArrayList();
        Env.getDdlStmt(table, createTableStmt, null, null, false, true /* hide password */, -1L);
        return createTableStmt.get(0);
    }

    private static void checkTableEqual(Table newTable, Table existedTable, int rollupSize) {
        List<String> newCreateTableStmt = Lists.newArrayList();
        List<String> newAddRollupStmt = Lists.newArrayList();
        Env.getDdlStmt(newTable, newCreateTableStmt, null, newAddRollupStmt, false, true /* hide password */, -1L);
        List<String> existedTableStmt = Lists.newArrayList();
        List<String> existedAddRollupStmt = Lists.newArrayList();
        Env.getDdlStmt(existedTable, existedTableStmt, null, existedAddRollupStmt, false, true /* hide password */,
                -1L);
        Assertions.assertEquals(newCreateTableStmt.get(0).replace(newTable.getName(), existedTable.getName()),
                existedTableStmt.get(0));
        checkTableRollup(existedAddRollupStmt, newAddRollupStmt, newTable.getName(), existedTable.getName(),
                rollupSize);
    }

    private static void checkTableRollup(List<String> existedAddRollupStmt, List<String> newAddRollupStmt,
            String newTableName, String existedTableName, int rollupSize) {
        if (rollupSize != 0) {
            List<String> addRollupStmt = Lists.newArrayList();
            for (String aaRollupStmt : newAddRollupStmt) {
                addRollupStmt.add(aaRollupStmt.replace(newTableName, existedTableName));
            }
            Assertions.assertEquals(addRollupStmt.size(), rollupSize);
            Assertions.assertTrue(existedAddRollupStmt.containsAll(addRollupStmt));
        }
    }

    private void checkCreateOlapTableLike(String createTableSql, String createTableLikeSql, String newDbName,
            String existedDbName, String newTblName, String existedTblName) throws Exception {
        checkCreateOlapTableLike(createTableSql, createTableLikeSql, newDbName, existedDbName, newTblName,
                existedTblName, 0);
    }

    private void checkCreateOlapTableLike(String createTableSql, String createTableLikeSql, String newDbName,
            String existedDbName, String newTblName, String existedTblName, int rollupSize) throws Exception {
        createTable(createTableSql);
        createTableLike(createTableLikeSql);
        Database newDb =
                Env.getCurrentInternalCatalog().getDbOrDdlException("" + newDbName);
        Database existedDb = Env.getCurrentInternalCatalog()
                .getDbOrDdlException("" + existedDbName);
        OlapTable newTbl = (OlapTable) newDb.getTableOrDdlException(newTblName);
        OlapTable existedTbl = (OlapTable) existedDb.getTableOrDdlException(existedTblName);
        checkTableEqual(newTbl, existedTbl, rollupSize);
    }

    private void checkCreateMysqlTableLike(String createTableSql, String createTableLikeSql, String newDbName,
            String existedDbName, String newTblName, String existedTblName) throws Exception {

        createTable(createTableSql);
        createTableLike(createTableLikeSql);
        Database newDb =
                Env.getCurrentInternalCatalog().getDbOrDdlException("" + newDbName);
        Database existedDb = Env.getCurrentInternalCatalog()
                .getDbOrDdlException("" + existedDbName);
        OlapTable newTbl = (OlapTable) newDb.getTableOrDdlException(newTblName);
        OlapTable existedTbl = (OlapTable) existedDb.getTableOrDdlException(existedTblName);
        checkTableEqual(newTbl, existedTbl, 0);
    }

    @Test
    public void testDeepCopyOfDistributionInfo() throws Exception {
        String createTableSql = "CREATE TABLE IF NOT EXISTS test.bucket_distribution_test (\n"
                + "  `dt` bigint(20) NULL COMMENT \"\",\n" + "  `id1` bigint(20) NULL COMMENT \"\",\n"
                + "  `last_time` varchar(20) MAX NULL COMMENT \"\"\n" + ") ENGINE=OLAP\n"
                + "AGGREGATE KEY(`dt`, `id1`) \n" + "PARTITION BY RANGE(`dt`) \n" + "(\n"
                + "    PARTITION p1 VALUES  [(\"20220101\"),(\"20220201\")),\n"
                + "    partition p2 VALUES  [(\"20211201\"),(\"20220101\"))\n" + ")\n"
                + "DISTRIBUTED BY HASH(`id1`) BUCKETS 1\n" + "PROPERTIES (\n" + "\"replication_num\" = \"1\"\n" + ");";
        createTable(createTableSql);
        Database db = Env.getCurrentInternalCatalog().getDbOrMetaException("test");
        OlapTable table = (OlapTable) db.getTableOrDdlException("bucket_distribution_test");
        DistributionInfo defaultInfo = table.getDefaultDistributionInfo();
        DistributionInfo previous = null;
        for (Partition p : table.getPartitions()) {
            Assertions.assertFalse(p.getDistributionInfo() == defaultInfo);
            Assertions.assertFalse(p.getDistributionInfo() == previous);
            previous = p.getDistributionInfo();
        }
    }

    @Test
    public void testNormal() throws Exception {
        // 1. creat table with single partition
        String createTableSql = "create table test.testTbl1\n" + "(k1 int, k2 int)\n" + "duplicate key(k1)\n"
                + "distributed by hash(k2) buckets 1\n" + "properties('replication_num' = '1'); ";
        String createTableLikeSql = "create table test.testTbl1_like like test.testTbl1";
        String newDbName = "test";
        String newTblName = "testTbl1_like";
        String existedTblName = "testTbl1";
        checkCreateOlapTableLike(createTableSql, createTableLikeSql, newDbName, newDbName, newTblName, existedTblName);
        // 2. create table with hash partition
        String createTableWithHashPartitionSql =
                "create table test.testTbl2\n" + "(k1 int, k2 int)\n" + "duplicate key(k1)\n"
                        + "partition by range(k2)\n" + "(partition p1 values less than(\"10\"))\n"
                        + "distributed by hash(k2) buckets 1\n" + "properties('replication_num' = '1'); ";
        String createTableLikeSql2 = "create table test.testTbl2_like like test.testTbl2";
        String newDbName2 = "test";
        String newTblName2 = "testTbl2_like";
        String existedTblName2 = "testTbl2";
        checkCreateOlapTableLike(createTableWithHashPartitionSql, createTableLikeSql2, newDbName2, newDbName2,
                newTblName2, existedTblName2);
        // 3. create aggregate table
        String createAggTableSql3 =
                "create table test.testTbl3\n" + "(k1 varchar(40), k2 int, v1 int sum)\n" + "partition by range(k2)\n"
                        + "(partition p1 values less than(\"10\"))\n" + "distributed by hash(k1) buckets 1\n"
                        + "properties('replication_num' = '1');";
        String createTableLikeSql3 = "create table test.testTbl3_like like test.testTbl3";
        String newDbName3 = "test";
        String newTblName3 = "testTbl3_like";
        String existedTblName3 = "testTbl3";
        checkCreateOlapTableLike(createAggTableSql3, createTableLikeSql3, newDbName3, newDbName3, newTblName3,
                existedTblName3);
        // 4. create aggregate table without partition
        String createAggTableWithoutPartitionSql4 =
                "create table test.testTbl4\n" + "(k1 varchar(40), k2 int, k3 int)\n" + "duplicate key(k1, k2, k3)\n"
                        + "partition by range(k2)\n" + "()\n" + "distributed by hash(k1) buckets 1\n"
                        + "properties('replication_num' = '1');";
        String createTableLikeSql4 = "create table test.testTbl4_like like test.testTbl4";
        String newDbName4 = "test";
        String newTblName4 = "testTbl4_like";
        String existedTblName4 = "testTbl4";
        checkCreateOlapTableLike(createAggTableWithoutPartitionSql4, createTableLikeSql4, newDbName4, newDbName4,
                newTblName4, existedTblName4);
        // 5. create table from different db
        String createTableFromDiffDb5 =
                "create table test.testTbl5\n" + "(k1 varchar(40), k2 int, k3 int)\n" + "duplicate key(k1, k2, k3)\n"
                        + "partition by range(k2)\n" + "()\n" + "distributed by hash(k1) buckets 1\n"
                        + "properties('replication_num' = '1');";
        String createTableLikeSql5 = "create table test2.testTbl5_like like test.testTbl5";
        String newDbName5 = "test2";
        String existedDbName5 = "test";
        String newTblName5 = "testTbl5_like";
        String existedTblName5 = "testTbl5";
        checkCreateOlapTableLike(createTableFromDiffDb5, createTableLikeSql5, newDbName5, existedDbName5, newTblName5,
                existedTblName5);
        // 6. create table from dynamic partition table
        String createDynamicTblSql =
                "CREATE TABLE test.`dynamic_partition_normal` (\n" + "  `k1` date NULL COMMENT \"\",\n"
                        + "  `k2` int NULL COMMENT \"\",\n" + "  `k3` smallint NULL COMMENT \"\",\n"
                        + "  `v1` varchar(2048) NULL COMMENT \"\",\n" + "  `v2` datetime NULL COMMENT \"\"\n"
                        + ") ENGINE=OLAP\n" + "DUPLICATE KEY(`k1`, `k2`, `k3`)\n" + "COMMENT \"OLAP\"\n"
                        + "PARTITION BY RANGE (k1)\n" + "(\n" + "PARTITION p1 VALUES LESS THAN (\"2014-01-01\"),\n"
                        + "PARTITION p2 VALUES LESS THAN (\"2014-06-01\"),\n"
                        + "PARTITION p3 VALUES LESS THAN (\"2014-12-01\")\n" + ")\n"
                        + "DISTRIBUTED BY HASH(`k1`) BUCKETS 32\n" + "PROPERTIES (\n" + "\"replication_num\" = \"1\",\n"
                        + "\"dynamic_partition.enable\" = \"true\",\n" + "\"dynamic_partition.start\" = \"-3\",\n"
                        + "\"dynamic_partition.end\" = \"3\",\n" + "\"dynamic_partition.time_unit\" = \"day\",\n"
                        + "\"dynamic_partition.prefix\" = \"p\",\n" + "\"dynamic_partition.buckets\" = \"1\"\n" + ");";
        String createTableLikeSql6 =
                "create table test.dynamic_partition_normal_like" + " like test.dynamic_partition_normal";
        String newDbName6 = "test";
        String newTblName6 = "dynamic_partition_normal_like";
        String existedTblName6 = "dynamic_partition_normal";
        checkCreateOlapTableLike(createDynamicTblSql, createTableLikeSql6, newDbName6, newDbName6, newTblName6,
                existedTblName6);
        // 7. create table from colocate table
        String createColocateTblSql = "create table test.colocateTbl (\n" + " `k1` int NULL COMMENT \"\",\n"
                + " `k2` varchar(10) NULL COMMENT \"\"\n" + ") ENGINE=OLAP\n" + "DUPLICATE KEY(`k1`, `k2`)\n"
                + "COMMENT \"OLAP\"\n" + "DISTRIBUTED BY HASH(`k1`, `k2`) BUCKETS 1\n" + "PROPERTIES (\n"
                + " \"replication_num\" = \"1\",\n" + " \"colocate_with\" = \"test_group\"\n" + ");";
        String createTableLikeSql7 = "create table test.colocateTbl_like like test.colocateTbl";
        String newDbName7 = "test";
        String newTblName7 = "colocateTbl_like";
        String existedTblName7 = "colocateTbl";
        checkCreateOlapTableLike(createColocateTblSql, createTableLikeSql7, newDbName7, newDbName7, newTblName7,
                existedTblName7);

        // 8. creat non-OLAP table
        String createNonOlapTableSql =
                "create table test.testMysqlTbl\n" + "(k1 DATE, k2 INT, k3 SMALLINT, k4 VARCHAR(2048), k5 DATETIME)\n"
                        + "ENGINE=OLAP\n" + "DUPLICATE KEY(k1, k2, k3)\n" + " DISTRIBUTED BY HASH(k1) BUCKETS 32\n" + "PROPERTIES (\n"
                        + "\"replication_num\" = \"1\"\n" + ");";
        String createTableLikeSql8 = "create table test.testMysqlTbl_like like test.testMysqlTbl";
        String newDbName8 = "test";
        String existedDbName8 = "test";
        String newTblName8 = "testMysqlTbl_like";
        String existedTblName8 = "testMysqlTbl";
        checkCreateMysqlTableLike(createNonOlapTableSql, createTableLikeSql8, newDbName8, existedDbName8, newTblName8,
                existedTblName8);

        // 9. test if not exist
        String createTableLikeSql9 = "create table test.testMysqlTbl_like like test.testMysqlTbl";
        try {
            createTableLike(createTableLikeSql9);
            Assertions.fail();
        } catch (Exception e) {
            Assertions.assertTrue(e.getMessage().contains("already exists"));
        }
        createTableLikeSql9 = "create table if not exists test.testMysqlTbl_like like test.testMysqlTbl";
        try {
            createTableLike(createTableLikeSql9);
        } catch (Exception e) {
            Assertions.fail(e.getMessage());
        }

        // 10. test create table like with rollup
        String createTableWithRollup =
                "CREATE TABLE IF NOT EXISTS test.table_with_rollup\n" + "(\n" + "    event_day DATE,\n"
                        + "    siteid INT DEFAULT '10',\n" + "    citycode SMALLINT,\n"
                        + "    username VARCHAR(32) DEFAULT '',\n" + "    pv BIGINT SUM DEFAULT '0'\n" + ")\n"
                        + "AGGREGATE KEY(event_day, siteid, citycode, username)\n" + "PARTITION BY RANGE(event_day)\n"
                        + "(\n" + "    PARTITION p201706 VALUES LESS THAN ('2021-07-01'),\n"
                        + "    PARTITION p201707 VALUES LESS THAN ('2021-08-01'),\n"
                        + "    PARTITION p201708 VALUES LESS THAN ('2021-09-01')\n" + ")\n"
                        + "DISTRIBUTED BY HASH(siteid) BUCKETS 10\n" + "ROLLUP\n" + "(\n" + "r(event_day,pv),\n"
                        + "r1(event_day,siteid,pv),\n" + "r2(siteid,pv),\n" + "r3(siteid,citycode,username,pv)\n"
                        + ")\n" + "PROPERTIES(\"replication_num\" = \"1\");";

        String createTableLikeWithRollupSql1Dot1 =
                "create table test.table_like_rollup" + " like test.table_with_rollup with rollup (r1,r2)";
        String createTableLikeWithRollupSql1Dot2 =
                "create table test.table_like_rollup1" + " like test.table_with_rollup with rollup";

        String newDbName10 = "test";
        String existedDbName10 = "test";
        String newTblName10Dot1 = "table_like_rollup";
        String newTblName10Dot2 = "table_like_rollup1";
        String existedTblName10 = "table_with_rollup";
        checkCreateOlapTableLike(createTableWithRollup, createTableLikeWithRollupSql1Dot1, newDbName10, existedDbName10,
                newTblName10Dot1, existedTblName10, 2);
        checkCreateOlapTableLike(createTableWithRollup, createTableLikeWithRollupSql1Dot2, newDbName10, existedDbName10,
                newTblName10Dot2, existedTblName10, 4);

        String createTableLikeWithRollupSql2Dot1 =
                "create table test2.table_like_rollup" + " like test.table_with_rollup with rollup (r1,r2)";
        String createTableLikeWithRollupSql2Dot2 =
                "create table test2.table_like_rollup1" + " like test.table_with_rollup with rollup";

        String newDbName11 = "test2";
        String existedDbName11 = "test";
        String newTblName11Dot1 = "table_like_rollup";
        String newTblName11Dot2 = "table_like_rollup1";
        String existedTblName11 = "table_with_rollup";
        checkCreateOlapTableLike(createTableWithRollup, createTableLikeWithRollupSql2Dot1, newDbName11, existedDbName11,
                newTblName11Dot1, existedTblName11, 2);
        checkCreateOlapTableLike(createTableWithRollup, createTableLikeWithRollupSql2Dot2, newDbName11, existedDbName11,
                newTblName11Dot2, existedTblName11, 4);

    }

    @Test
    public void testAbnormal() {
        // 1. create table with same name
        String createTableSql = "create table test.testAbTbl1\n" + "(k1 int, k2 int)\n" + "duplicate key(k1)\n"
                + "distributed by hash(k2) buckets 1\n" + "properties('replication_num' = '1'); ";
        String createTableLikeSql = "create table test.testAbTbl1 like test.testAbTbl1";
        String newDbName = "test";
        String newTblName = "testAbTbl1";
        ExceptionChecker.expectThrowsWithMsg(DdlException.class, "Table 'testAbTbl1' already exists",
                () -> checkCreateOlapTableLike(createTableSql, createTableLikeSql, newDbName, newDbName, newTblName,
                        newTblName));
        // 2. create table with not existed DB
        String createTableSql2 = "create table test.testAbTbl2\n" + "(k1 int, k2 int)\n" + "duplicate key(k1)\n"
                + "distributed by hash(k2) buckets 1\n" + "properties('replication_num' = '1'); ";
        String createTableLikeSql2 = "create table fake_test.testAbTbl2_like like test.testAbTbl1";
        String newDbName2 = "fake_test";
        String existedDbName2 = "test";
        String newTblName2 = "testAbTbl2_like";
        String existedTblName2 = "testAbTbl1";
        ExceptionChecker.expectThrowsWithMsg(DdlException.class, "Unknown database 'fake_test'",
                () -> checkCreateOlapTableLike(createTableSql2, createTableLikeSql2, newDbName2, existedDbName2,
                        newTblName2, existedTblName2));

        //3. add not existed rollup
        String createTableWithRollup =
                "CREATE TABLE IF NOT EXISTS test.table_with_rollup\n" + "(\n" + "    event_day DATE,\n"
                        + "    siteid INT DEFAULT '10',\n" + "    citycode SMALLINT,\n"
                        + "    username VARCHAR(32) DEFAULT '',\n" + "    pv BIGINT SUM DEFAULT '0'\n" + ")\n"
                        + "AGGREGATE KEY(event_day, siteid, citycode, username)\n" + "PARTITION BY RANGE(event_day)\n"
                        + "(\n" + "    PARTITION p201706 VALUES LESS THAN ('2021-07-01'),\n"
                        + "    PARTITION p201707 VALUES LESS THAN ('2021-08-01'),\n"
                        + "    PARTITION p201708 VALUES LESS THAN ('2021-09-01')\n" + ")\n"
                        + "DISTRIBUTED BY HASH(siteid) BUCKETS 10\n" + "ROLLUP\n" + "(\n" + "r(event_day,pv),\n"
                        + "r1(event_day,siteid,pv),\n" + "r2(siteid,pv),\n" + "r3(siteid,citycode,username,pv)\n"
                        + ")\n" + "PROPERTIES(\"replication_num\" = \"1\");";

        String createTableLikeWithRollupSq3 =
                "create table test.table_like_rollup" + " like test.table_with_rollup with rollup (r11)";

        String newDbName3 = "test";
        String existedDbName3 = "test";
        String newTblName3 = "table_like_rollup";
        String existedTblName3 = "table_with_rollup";
        ExceptionChecker.expectThrowsWithMsg(DdlException.class,
                "Rollup index[r11] not exists in Table[table_with_rollup]",
                () -> checkCreateOlapTableLike(createTableWithRollup, createTableLikeWithRollupSq3, newDbName3,
                        existedDbName3, newTblName3, existedTblName3, 1));
    }

    @Test
    public void testTimestampTzLessThanPartitionCreateTableAcceptsExplicitOffset() throws Exception {
        String tableName = "test_timestamptz_less_than_create";
        String createTableSql = "CREATE TABLE test." + tableName + " (\n"
                + "  `ts` TIMESTAMPTZ(6) NOT NULL,\n"
                + "  `seq` INT NOT NULL\n"
                + ")\n"
                + "UNIQUE KEY(`ts`)\n"
                + "PARTITION BY RANGE(`ts`) (\n"
                + "  PARTITION p0 VALUES LESS THAN ('2024-01-15 13:00:00 +00:00'),\n"
                + "  PARTITION p1 VALUES LESS THAN ('2024-01-15 14:00:00 +00:00')\n"
                + ")\n"
                + "DISTRIBUTED BY HASH(`ts`) BUCKETS 1\n"
                + "PROPERTIES (\n"
                + "  \"replication_num\" = \"1\",\n"
                + "  \"enable_unique_key_merge_on_write\" = \"true\"\n"
                + ");";

        String originalTimeZone = connectContext.getSessionVariable().getTimeZone();
        try {
            connectContext.getSessionVariable().setTimeZone("+00:00");
            createTable(createTableSql);

            Database db = Env.getCurrentInternalCatalog().getDbOrDdlException("test");
            OlapTable table = (OlapTable) db.getTableOrDdlException(tableName);

            String createStmt = getCreateTableStmt(table);
            Assertions.assertTrue(createStmt.contains(
                    "PARTITION p0 VALUES [('0000-01-01 00:00:00.000000+00:00'), ('2024-01-15 13:00:00.000000+00:00'))"),
                    createStmt);
            Assertions.assertTrue(createStmt.contains(
                    "PARTITION p1 VALUES [('2024-01-15 13:00:00.000000+00:00'), ('2024-01-15 14:00:00.000000+00:00'))"),
                    createStmt);
        } finally {
            connectContext.getSessionVariable().setTimeZone(originalTimeZone);
        }
    }

    @Test
    public void testTimestampTzRangePartitionCreateTableAcceptsNamedAndLowercaseZones() throws Exception {
        String tableName = "test_timestamptz_named_lowercase_zone_create";
        String createTableSql = "CREATE TABLE test." + tableName + " (\n"
                + "  `ts` TIMESTAMPTZ(6) NOT NULL,\n"
                + "  `seq` INT NOT NULL\n"
                + ")\n"
                + "UNIQUE KEY(`ts`)\n"
                + "PARTITION BY RANGE(`ts`) (\n"
                + "  PARTITION p1 VALUES [('2024-01-15 20:00:00Asia/Shanghai'), ('2024-01-15 13:00:00    uTc')),\n"
                + "  PARTITION p2 VALUES [('2024-01-15 13:00:00    uTc'), ('2024-01-15 22:00:00 Asia/Shanghai'))\n"
                + ")\n"
                + "DISTRIBUTED BY HASH(`ts`) BUCKETS 1\n"
                + "PROPERTIES (\n"
                + "  \"replication_num\" = \"1\",\n"
                + "  \"enable_unique_key_merge_on_write\" = \"true\"\n"
                + ");";

        String originalTimeZone = connectContext.getSessionVariable().getTimeZone();
        try {
            connectContext.getSessionVariable().setTimeZone("America/New_York");
            createTable(createTableSql);

            Database db = Env.getCurrentInternalCatalog().getDbOrDdlException("test");
            OlapTable table = (OlapTable) db.getTableOrDdlException(tableName);

            String createStmt = getCreateTableStmt(table);
            Assertions.assertTrue(createStmt.contains(
                    "PARTITION p1 VALUES [('2024-01-15 12:00:00.000000+00:00'), ('2024-01-15 13:00:00.000000+00:00'))"),
                    createStmt);
            Assertions.assertTrue(createStmt.contains(
                    "PARTITION p2 VALUES [('2024-01-15 13:00:00.000000+00:00'), ('2024-01-15 14:00:00.000000+00:00'))"),
                    createStmt);
        } finally {
            connectContext.getSessionVariable().setTimeZone(originalTimeZone);
        }
    }

    @Test
    public void testTimestampTzLessThanPartitionCreateTableUsesSessionTimezoneWithoutOffset() throws Exception {
        String tableName = "test_timestamptz_less_than_session_tz";
        String createTableSql = "CREATE TABLE test." + tableName + " (\n"
                + "  `ts` TIMESTAMPTZ(6) NOT NULL,\n"
                + "  `seq` INT NOT NULL\n"
                + ")\n"
                + "UNIQUE KEY(`ts`)\n"
                + "PARTITION BY RANGE(`ts`) (\n"
                + "  PARTITION p0 VALUES LESS THAN ('2024-01-15 13:00:00'),\n"
                + "  PARTITION p1 VALUES LESS THAN ('2024-01-15 14:00:00')\n"
                + ")\n"
                + "DISTRIBUTED BY HASH(`ts`) BUCKETS 1\n"
                + "PROPERTIES (\n"
                + "  \"replication_num\" = \"1\",\n"
                + "  \"enable_unique_key_merge_on_write\" = \"true\"\n"
                + ");";

        String originalTimeZone = connectContext.getSessionVariable().getTimeZone();
        try {
            connectContext.getSessionVariable().setTimeZone("America/New_York");
            createTable(createTableSql);

            Database db = Env.getCurrentInternalCatalog().getDbOrDdlException("test");
            OlapTable table = (OlapTable) db.getTableOrDdlException(tableName);

            String createStmt = getCreateTableStmt(table);
            Assertions.assertTrue(createStmt.contains(
                    "PARTITION p0 VALUES [('0000-01-01 00:00:00.000000+00:00'), ('2024-01-15 18:00:00.000000+00:00'))"),
                    createStmt);
            Assertions.assertTrue(createStmt.contains(
                    "PARTITION p1 VALUES [('2024-01-15 18:00:00.000000+00:00'), ('2024-01-15 19:00:00.000000+00:00'))"),
                    createStmt);
        } finally {
            connectContext.getSessionVariable().setTimeZone(originalTimeZone);
        }
    }

    @Test
    public void testTimestampTzRangePartitionCreateLikeKeepsUtcBoundary() throws Exception {
        String sourceTableName = "test_timestamptz_range_like_src";
        String cloneTableName = "test_timestamptz_range_like_clone";
        String createSourceTableSql = "CREATE TABLE test." + sourceTableName + " (\n"
                + "  `ts` TIMESTAMPTZ(6) NOT NULL,\n"
                + "  `seq` INT NOT NULL\n"
                + ")\n"
                + "UNIQUE KEY(`ts`)\n"
                + "PARTITION BY RANGE(`ts`) (\n"
                + "  PARTITION p1 VALUES [('2024-01-15 12:00:00 +00:00'), ('2024-01-15 13:00:00 +00:00')),\n"
                + "  PARTITION p2 VALUES [('2024-01-15 13:00:00 +00:00'), ('2024-01-15 14:00:00 +00:00'))\n"
                + ")\n"
                + "DISTRIBUTED BY HASH(`ts`) BUCKETS 1\n"
                + "PROPERTIES (\n"
                + "  \"replication_num\" = \"1\",\n"
                + "  \"enable_unique_key_merge_on_write\" = \"true\"\n"
                + ");";
        String createLikeSql = "CREATE TABLE test." + cloneTableName + " LIKE test." + sourceTableName;

        String originalTimeZone = connectContext.getSessionVariable().getTimeZone();
        try {
            connectContext.getSessionVariable().setTimeZone("+00:00");
            createTable(createSourceTableSql);

            connectContext.getSessionVariable().setTimeZone("Asia/Shanghai");
            createTableLike(createLikeSql);

            Database db = Env.getCurrentInternalCatalog().getDbOrDdlException("test");
            OlapTable sourceTable = (OlapTable) db.getTableOrDdlException(sourceTableName);
            OlapTable cloneTable = (OlapTable) db.getTableOrDdlException(cloneTableName);

            String sourceCreateStmt = getCreateTableStmt(sourceTable);
            Assertions.assertTrue(sourceCreateStmt.contains(
                    "PARTITION p1 VALUES [('2024-01-15 12:00:00.000000+00:00'), ('2024-01-15 13:00:00.000000+00:00'))"));
            Assertions.assertTrue(sourceCreateStmt.contains(
                    "PARTITION p2 VALUES [('2024-01-15 13:00:00.000000+00:00'), ('2024-01-15 14:00:00.000000+00:00'))"));
            checkTableEqual(cloneTable, sourceTable, 0);
        } finally {
            connectContext.getSessionVariable().setTimeZone(originalTimeZone);
        }
    }

    @Test
    public void checkSyncedTableWithRollup() throws Exception {
        String createTableWithRollup = "CREATE TABLE IF NOT EXISTS test.table_with_rollup_synced\n" + "(\n"
                        + "    event_day DATE,\n"
                        + "    siteid INT DEFAULT '10',\n" + "    citycode SMALLINT,\n"
                        + "    username VARCHAR(32) DEFAULT '',\n" + "    pv BIGINT SUM DEFAULT '0'\n" + ")\n"
                        + "AGGREGATE KEY(event_day, siteid, citycode, username)\n"
                        + "PARTITION BY RANGE(event_day)\n"
                        + "(\n" + "    PARTITION p201706 VALUES LESS THAN ('2021-07-01'),\n"
                        + "    PARTITION p201707 VALUES LESS THAN ('2021-08-01'),\n"
                        + "    PARTITION p201708 VALUES LESS THAN ('2021-09-01')\n" + ")\n"
                        + "DISTRIBUTED BY HASH(siteid) BUCKETS 10\n" + "ROLLUP\n" + "(\n" + "r(event_day,pv),\n"
                        + "r1(event_day,siteid,pv),\n" + "r2(siteid,pv),\n" + "r3(siteid,citycode,username,pv)\n"
                        + ")\n" + "PROPERTIES(\"replication_num\" = \"1\");";

        String createTableLikeWithRollupSql = "create table test.table_like_rollup2"
                        + " like test.table_with_rollup_synced with rollup";

        String existedDbName = "test";
        String existedTblName = "table_with_rollup_synced";

        createTable(createTableWithRollup);
        createTableLike(createTableLikeWithRollupSql);

        Database existedDb = Env.getCurrentInternalCatalog()
                        .getDbOrDdlException(existedDbName);
        OlapTable existedTbl = (OlapTable) existedDb.getTableOrDdlException(existedTblName);
        List<String> existedTableStmt = Lists.newArrayList();
        List<String> existedAddRollupStmt = Lists.newArrayList();
        Env.getSyncedDdlStmt(existedTbl, existedTableStmt, null, existedAddRollupStmt, false, true,
                        -1L);

        Assertions.assertTrue(existedTableStmt.toString().contains("r1 (event_day, siteid, pv)"));
        Assertions.assertTrue(existedTableStmt.toString().contains("r3 (siteid, citycode, username, pv)"));
        Assertions.assertTrue(existedTableStmt.toString().contains("r (event_day, pv)"));
        Assertions.assertTrue(existedTableStmt.toString().contains("r2 (siteid, pv)"));
    }

    @Test
    public void checkSyncedTableWithOutRollup() throws Exception {
        String createTableWithRollup = "CREATE TABLE IF NOT EXISTS test.table_without_rollup_synced\n" + "(\n"
                        + "    event_day DATE,\n"
                        + "    siteid INT DEFAULT '10',\n" + "    citycode SMALLINT,\n"
                        + "    username VARCHAR(32) DEFAULT '',\n" + "    pv BIGINT SUM DEFAULT '0'\n" + ")\n"
                        + "AGGREGATE KEY(event_day, siteid, citycode, username)\n"
                        + "PARTITION BY RANGE(event_day)\n"
                        + "(\n" + "    PARTITION p201706 VALUES LESS THAN ('2021-07-01'),\n"
                        + "    PARTITION p201707 VALUES LESS THAN ('2021-08-01'),\n"
                        + "    PARTITION p201708 VALUES LESS THAN ('2021-09-01')\n" + ")\n"
                        + "DISTRIBUTED BY HASH(siteid) BUCKETS 10\n"
                        + "PROPERTIES(\"replication_num\" = \"1\");";

        String existedDbName = "test";
        String existedTblName = "table_without_rollup_synced";

        createTable(createTableWithRollup);

        Database existedDb = Env.getCurrentInternalCatalog()
                        .getDbOrDdlException(existedDbName);
        OlapTable existedTbl = (OlapTable) existedDb.getTableOrDdlException(existedTblName);
        List<String> existedTableStmt = Lists.newArrayList();
        List<String> existedAddRollupStmt = Lists.newArrayList();
        Env.getSyncedDdlStmt(existedTbl, existedTableStmt, null, existedAddRollupStmt, false, true,
                        -1L);

        Assertions.assertTrue(!existedTableStmt.toString().contains("ROLLUP"));
    }

    @Test
    public void checkSyncedTableWithPartialRollup() throws Exception {
        String createTableWithRollup = "CREATE TABLE IF NOT EXISTS test.table_with_partial_rollup_synced\n" + "(\n"
                        + "    event_day DATE,\n"
                        + "    siteid INT DEFAULT '10',\n" + "    citycode SMALLINT,\n"
                        + "    username VARCHAR(32) DEFAULT '',\n" + "    pv BIGINT SUM DEFAULT '0'\n" + ")\n"
                        + "AGGREGATE KEY(event_day, siteid, citycode, username)\n"
                        + "PARTITION BY RANGE(event_day)\n"
                        + "(\n" + "    PARTITION p201706 VALUES LESS THAN ('2021-07-01'),\n"
                        + "    PARTITION p201707 VALUES LESS THAN ('2021-08-01'),\n"
                        + "    PARTITION p201708 VALUES LESS THAN ('2021-09-01')\n" + ")\n"
                        + "DISTRIBUTED BY HASH(siteid) BUCKETS 10\n" + "ROLLUP\n" + "(\n" + "r(event_day,pv)\n"
                        + ")\n" + "PROPERTIES(\"replication_num\" = \"1\");";

        String existedDbName = "test";
        String existedTblName = "table_with_partial_rollup_synced";

        createTable(createTableWithRollup);

        Database existedDb = Env.getCurrentInternalCatalog()
                        .getDbOrDdlException(existedDbName);
        OlapTable existedTbl = (OlapTable) existedDb.getTableOrDdlException(existedTblName);
        List<String> existedTableStmt = Lists.newArrayList();
        List<String> existedAddRollupStmt = Lists.newArrayList();
        Env.getSyncedDdlStmt(existedTbl, existedTableStmt, null, existedAddRollupStmt, false, true,
                        -1L);

        Assertions.assertTrue(!existedTableStmt.toString().contains("r (event_day, pv),"));
        Assertions.assertTrue(existedTableStmt.toString().contains("r (event_day, pv)"));
    }
}
