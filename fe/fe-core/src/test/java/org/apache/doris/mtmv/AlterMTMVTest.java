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

package org.apache.doris.mtmv;

import org.apache.doris.alter.Alter;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.Table;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.common.util.DebugPointUtil;
import org.apache.doris.job.common.TaskStatus;
import org.apache.doris.job.extensions.mtmv.MTMVTask;
import org.apache.doris.job.extensions.mtmv.MTMVTask.MTMVTaskTriggerMode;
import org.apache.doris.job.extensions.mtmv.MTMVTaskContext;
import org.apache.doris.mtmv.MTMVRefreshEnum.MTMVState;
import org.apache.doris.mtmv.MTMVRefreshEnum.RefreshMethod;
import org.apache.doris.mtmv.ivm.IvmInfo;
import org.apache.doris.mtmv.ivm.IvmUtil;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.persist.AlterMTMV;
import org.apache.doris.persist.ReplaceTableOperationLog;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.utframe.TestWithFeService;

import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;


public class AlterMTMVTest extends TestWithFeService {
    @Override
    protected void runBeforeAll() throws Exception {
        Config.enable_table_stream = true;
    }

    @Test
    public void testAlterMTMV() throws Exception {
        createDatabaseAndUse("test");

        createTable("CREATE TABLE `stu` (`sid` int(32) NULL, `sname` varchar(32) NULL)\n"
                + "ENGINE=OLAP\n"
                + "DUPLICATE KEY(`sid`)\n"
                + "DISTRIBUTED BY HASH(`sid`) BUCKETS 1\n"
                + "PROPERTIES ('replication_allocation' = 'tag.location.default: 1')");

        createMvByNereids("CREATE MATERIALIZED VIEW mv_a BUILD DEFERRED REFRESH COMPLETE ON COMMIT\n"
                + "DISTRIBUTED BY HASH(`sid`) BUCKETS 1\n"
                + "PROPERTIES ('replication_allocation' = 'tag.location.default: 1') "
                + "AS select * from stu limit 1");

        alterMv("ALTER MATERIALIZED VIEW mv_a RENAME mv_b");
        alterMv("ALTER MATERIALIZED VIEW test.mv_b RENAME test.mv_c");

        MTMVRelationManager relationManager = Env.getCurrentEnv().getMtmvService().getRelationManager();
        Table table = Env.getCurrentInternalCatalog().getDb("test").get().getTableOrMetaException("stu");
        Set<BaseTableInfo> allMTMVs = relationManager.getMtmvsByBaseTable(new BaseTableInfo(table));
        boolean hasMvA = false;
        boolean hasMvB = false;
        boolean hasMvC = false;
        for (BaseTableInfo mtmv : allMTMVs) {
            if ("mv_a".equals(mtmv.getTableName())) {
                hasMvA = true;
            }
            if ("mv_b".equals(mtmv.getTableName())) {
                hasMvB = true;
            }
            if ("mv_c".equals(mtmv.getTableName())) {
                hasMvC = true;
            }
        }
        Assertions.assertFalse(hasMvA);
        Assertions.assertFalse(hasMvB);
        Assertions.assertTrue(hasMvC);


        createTable("CREATE TABLE `stu1` (`sid` int(32) NULL, `sname` varchar(32) NULL)\n"
                + "ENGINE=OLAP\n"
                + "DUPLICATE KEY(`sid`)\n"
                + "DISTRIBUTED BY HASH(`sid`) BUCKETS 1\n"
                + "PROPERTIES ('replication_allocation' = 'tag.location.default: 1')");

        DdlException exception = Assertions.assertThrows(DdlException.class, () ->
                alterTableSync("ALTER TABLE stu1 REPLACE WITH TABLE mv_c PROPERTIES('swap' = 'true')"));
        Assertions.assertEquals("errCode = 2, detailMessage = replace table[mv_c] cannot be a materialized view",
                exception.getMessage());

        createDatabaseAndUse("Test");
        createTable("CREATE TABLE `case_stu` (`sid` int(32) NULL, `sname` varchar(32) NULL)\n"
                + "ENGINE=OLAP\n"
                + "DUPLICATE KEY(`sid`)\n"
                + "DISTRIBUTED BY HASH(`sid`) BUCKETS 1\n"
                + "PROPERTIES ('replication_allocation' = 'tag.location.default: 1')");
        createMvByNereids("CREATE MATERIALIZED VIEW mv_case BUILD DEFERRED REFRESH COMPLETE ON COMMIT\n"
                + "DISTRIBUTED BY HASH(`sid`) BUCKETS 1\n"
                + "PROPERTIES ('replication_allocation' = 'tag.location.default: 1') "
                + "AS select * from case_stu limit 1");

        AnalysisException renameException = Assertions.assertThrows(AnalysisException.class, () ->
                alterMv("ALTER MATERIALIZED VIEW Test.mv_case RENAME test.mv_case_new"));
        Assertions.assertEquals("Can not rename materialized view to another database or catalog",
                renameException.getMessage());
    }

    // --- P0-3: Block ALTER to/from INCREMENTAL refresh method ---

    @Test
    public void testAlterFromCompleteToIncrementalRejected() throws Exception {
        createDatabaseAndUse("alter_test");
        createTable("CREATE TABLE alter_test.alt_base (k1 int, v1 int)\n"
                + "DUPLICATE KEY(k1)\n"
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                + "PROPERTIES ('replication_num' = '1')");
        createMvByNereids("CREATE MATERIALIZED VIEW alt_complete_mv\n"
                + " BUILD DEFERRED REFRESH COMPLETE ON MANUAL\n"
                + " DISTRIBUTED BY RANDOM BUCKETS 2\n"
                + " PROPERTIES ('replication_num' = '1')\n"
                + " AS SELECT k1, v1 FROM alt_base");
        Exception ex = Assertions.assertThrows(Exception.class,
                () -> alterMv("ALTER MATERIALIZED VIEW alt_complete_mv\n"
                        + " REFRESH INCREMENTAL ON MANUAL"));
        Assertions.assertTrue(ex.getMessage().contains("Cannot ALTER refresh method to INCREMENTAL"),
                "unexpected message: " + ex.getMessage());
    }

    @Test
    public void testAlterFromIncrementalToCompleteRejected() throws Exception {
        createDatabaseAndUse("alter_test2");
        createTableWithChangelog("CREATE TABLE alter_test2.alt_base2 (k1 int, v1 int)\n"
                + "DUPLICATE KEY(k1)\n"
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                + "PROPERTIES ('replication_num' = '1', 'changelog.enable' = 'true')");
        createMvByNereids("CREATE MATERIALIZED VIEW alt_incr_mv\n"
                + " BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL\n"
                + " DISTRIBUTED BY RANDOM BUCKETS 2\n"
                + " PROPERTIES ('replication_num' = '1')\n"
                + " AS SELECT k1, v1 FROM alt_base2");
        Exception ex = Assertions.assertThrows(Exception.class,
                () -> alterMv("ALTER MATERIALIZED VIEW alt_incr_mv\n"
                        + " REFRESH COMPLETE ON MANUAL"));
        Assertions.assertTrue(ex.getMessage().contains("Cannot ALTER the refresh method of an INCREMENTAL"),
                "unexpected message: " + ex.getMessage());
    }

    @Test
    public void testAlterFromIncrementalToAutoRejected() throws Exception {
        createDatabaseAndUse("alter_test3");
        createTableWithChangelog("CREATE TABLE alter_test3.alt_base3 (k1 int, v1 int)\n"
                + "DUPLICATE KEY(k1)\n"
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                + "PROPERTIES ('replication_num' = '1', 'changelog.enable' = 'true')");
        createMvByNereids("CREATE MATERIALIZED VIEW alt_incr_mv3\n"
                + " BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL\n"
                + " DISTRIBUTED BY RANDOM BUCKETS 2\n"
                + " PROPERTIES ('replication_num' = '1')\n"
                + " AS SELECT k1, v1 FROM alt_base3");
        Exception ex = Assertions.assertThrows(Exception.class,
                () -> alterMv("ALTER MATERIALIZED VIEW alt_incr_mv3\n"
                        + " REFRESH AUTO ON MANUAL"));
        Assertions.assertTrue(ex.getMessage().contains("Cannot ALTER the refresh method of an INCREMENTAL"),
                "unexpected message: " + ex.getMessage());
    }

    @Test
    public void testAlterFromCompleteToAutoAllowed() throws Exception {
        createDatabaseAndUse("alter_test4");
        createTable("CREATE TABLE alter_test4.alt_base4 (k1 int, v1 int)\n"
                + "DUPLICATE KEY(k1)\n"
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                + "PROPERTIES ('replication_num' = '1')");
        createMvByNereids("CREATE MATERIALIZED VIEW alt_complete_mv4\n"
                + " BUILD DEFERRED REFRESH COMPLETE ON MANUAL\n"
                + " DISTRIBUTED BY RANDOM BUCKETS 2\n"
                + " PROPERTIES ('replication_num' = '1')\n"
                + " AS SELECT k1, v1 FROM alt_base4");
        // Should not throw
        alterMv("ALTER MATERIALIZED VIEW alt_complete_mv4\n"
                + " REFRESH AUTO ON MANUAL");
    }

    @Test
    public void testAlterIvmWindowLimitOnNonIvmRejected() throws Exception {
        createDatabaseAndUse("alter_ivm_window");
        createTable("CREATE TABLE alter_ivm_window.alt_base (k1 int, v1 int)\n"
                + "DUPLICATE KEY(k1)\n"
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                + "PROPERTIES ('replication_num' = '1')");
        createMvByNereids("CREATE MATERIALIZED VIEW alt_ivm_window_mv\n"
                + " BUILD DEFERRED REFRESH COMPLETE ON MANUAL\n"
                + " DISTRIBUTED BY RANDOM BUCKETS 2\n"
                + " PROPERTIES ('replication_num' = '1')\n"
                + " AS SELECT k1, v1 FROM alt_base");
        AnalysisException exception = Assertions.assertThrows(AnalysisException.class, () -> alterMv(
                "ALTER MATERIALIZED VIEW alt_ivm_window_mv"
                        + " SET ('ivm_partition_window_limit' = 'alt_base:1')"));
        Assertions.assertTrue(exception.getMessage().contains("can only be set on IVM"),
                exception.getMessage());
    }

    @Test
    public void testCreateIvmWindowLimitOnNonIvmAllowed() throws Exception {
        // REFRESH AUTO may probe IVM and fall back to a regular MTMV, so creation must not
        // reject the property on a non-IVM MV; it is simply ineffective there.
        createDatabaseAndUse("create_ivm_window");
        createTable("CREATE TABLE create_ivm_window.alt_base (k1 int, v1 int)\n"
                + "DUPLICATE KEY(k1)\n"
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                + "PROPERTIES ('replication_num' = '1')");
        createMvByNereids("CREATE MATERIALIZED VIEW create_ivm_window.alt_ivm_window_mv\n"
                + " BUILD DEFERRED REFRESH COMPLETE ON MANUAL\n"
                + " DISTRIBUTED BY RANDOM BUCKETS 2\n"
                + " PROPERTIES ('replication_num' = '1',"
                + " 'ivm_partition_window_limit' = 'alt_base:1')\n"
                + " AS SELECT k1, v1 FROM alt_base");
        // Should not throw.
    }

    @Test
    public void testCreateIvmWindowLimitUnknownTableRejected() throws Exception {
        // The base-table membership check runs at creation even for non-IVM MVs.
        createDatabaseAndUse("create_ivm_window_unknown");
        createTable("CREATE TABLE create_ivm_window_unknown.alt_base (k1 int, v1 int)\n"
                + "DUPLICATE KEY(k1)\n"
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                + "PROPERTIES ('replication_num' = '1')");
        Exception exception = Assertions.assertThrows(Exception.class, () -> createMvByNereids(
                "CREATE MATERIALIZED VIEW create_ivm_window_unknown.alt_ivm_mv\n"
                        + " BUILD DEFERRED REFRESH COMPLETE ON MANUAL\n"
                        + " DISTRIBUTED BY RANDOM BUCKETS 2\n"
                        + " PROPERTIES ('replication_num' = '1',"
                        + " 'ivm_partition_window_limit' = 'unknown_table:1')\n"
                        + " AS SELECT k1, v1 FROM alt_base"));
        Assertions.assertTrue(exception.getMessage().contains("not a base table"),
                exception.getMessage());
    }

    @Test
    public void testAlterIvmWindowLimitUnknownTableRejected() throws Exception {
        // ALTER on an IVM MV with a table that is not a base table is rejected.
        createDatabaseAndUse("alter_ivm_window_unknown_ivm");
        createTableWithChangelog("CREATE TABLE alter_ivm_window_unknown_ivm.alt_base (k1 int, v1 int)\n"
                + "DUPLICATE KEY(k1)\n"
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                + "PROPERTIES ('replication_num' = '1', 'changelog.enable' = 'true')");
        createMvByNereids("CREATE MATERIALIZED VIEW alter_ivm_window_unknown_ivm.alt_ivm_mv\n"
                + " BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL\n"
                + " DISTRIBUTED BY RANDOM BUCKETS 2\n"
                + " PROPERTIES ('replication_num' = '1')\n"
                + " AS SELECT k1, v1 FROM alt_base");
        AnalysisException exception = Assertions.assertThrows(AnalysisException.class, () -> alterMv(
                "ALTER MATERIALIZED VIEW alter_ivm_window_unknown_ivm.alt_ivm_mv"
                        + " SET ('ivm_partition_window_limit' = 'unknown_table:1')"));
        Assertions.assertTrue(exception.getMessage().contains("not a base table"),
                exception.getMessage());
    }

    @Test
    public void testNestedIvmWindowLimitAndExcludedTriggerTablesUseDirectBaseTables() throws Exception {
        createDatabaseAndUse("nested_ivm_direct_base");
        createTableWithChangelog("CREATE TABLE nested_ivm_direct_base.gp_base (k1 int, v1 int)\n"
                + "DUPLICATE KEY(k1)\n"
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                + "PROPERTIES ('replication_num' = '1', 'changelog.enable' = 'true')");
        boolean oldChangelog = Config.enable_feature_changelog;
        Config.enable_feature_changelog = true;
        try {
            createMvByNereids("CREATE MATERIALIZED VIEW nested_ivm_direct_base.gp_mv1\n"
                    + " BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL\n"
                    + " DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                    + " PROPERTIES ('replication_num' = '1', 'changelog.enable' = 'true')\n"
                    + " AS SELECT k1, v1 FROM gp_base");
        } finally {
            Config.enable_feature_changelog = oldChangelog;
        }
        Database db = Env.getCurrentInternalCatalog().getDbOrMetaException("nested_ivm_direct_base");

        // An ordinary nested MV (COMPLETE or AUTO fallback) keeps accepting a transitive input
        // in ivm_partition_window_limit
        createMvByNereids("CREATE MATERIALIZED VIEW nested_ivm_direct_base.gp_mv_complete\n"
                + " BUILD DEFERRED REFRESH COMPLETE ON MANUAL\n"
                + " DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                + " PROPERTIES ('replication_num' = '1',"
                + " 'ivm_partition_window_limit' = 'gp_base:1')\n"
                + " AS SELECT k1, v1 FROM gp_mv1");
        createMvByNereids("CREATE MATERIALIZED VIEW nested_ivm_direct_base.gp_mv_auto_fallback\n"
                + " BUILD DEFERRED REFRESH AUTO ON MANUAL\n"
                + " DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                + " PROPERTIES ('replication_num' = '1',"
                + " 'ivm_partition_window_limit' = 'gp_base:1')\n"
                + " AS SELECT k1, v1 FROM gp_mv1 ORDER BY k1 LIMIT 1");
        Assertions.assertFalse(((MTMV) db.getTableOrMetaException("gp_mv_auto_fallback")).isIvm());

        // A nested IVM MV whose grandparent has no changelog (excluded by its parent) still passes
        // CREATE stream prerequisite validation and provisions a stream only on its direct parent
        createTable("CREATE TABLE nested_ivm_direct_base.gp_no_cl (k1 int, v1 int)\n"
                + "DUPLICATE KEY(k1)\n"
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                + "PROPERTIES ('replication_num' = '1')");
        Config.enable_feature_changelog = true;
        try {
            createMvByNereids("CREATE MATERIALIZED VIEW nested_ivm_direct_base.gp_mv1_no_cl\n"
                    + " BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL\n"
                    + " DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                    + " PROPERTIES ('replication_num' = '1', 'changelog.enable' = 'true',"
                    + " 'excluded_trigger_tables' = 'gp_no_cl')\n"
                    + " AS SELECT k1, v1 FROM gp_no_cl");
        } finally {
            Config.enable_feature_changelog = oldChangelog;
        }
        createMvByNereids("CREATE MATERIALIZED VIEW nested_ivm_direct_base.gp_mv3\n"
                + " BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL\n"
                + " DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                + " PROPERTIES ('replication_num' = '1')\n"
                + " AS SELECT k1, v1 FROM gp_mv1_no_cl");
        MTMV gpMv3 = (MTMV) db.getTableOrMetaException("gp_mv3");
        Assertions.assertNull(db.getTableNullable(ivmStreamName(db, gpMv3.getId(), "gp_no_cl")));
        Assertions.assertNotNull(db.getTableNullable(ivmStreamName(db, gpMv3.getId(), "gp_mv1_no_cl")));

        // Creating gp_mv2 with grandparent table gp_base in ivm_partition_window_limit must be rejected
        Exception createEx = Assertions.assertThrows(Exception.class, () -> createMvByNereids(
                "CREATE MATERIALIZED VIEW nested_ivm_direct_base.gp_mv2_bad\n"
                        + " BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL\n"
                        + " DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                        + " PROPERTIES ('replication_num' = '1',"
                        + " 'ivm_partition_window_limit' = 'gp_base:1')\n"
                        + " AS SELECT k1, v1 FROM gp_mv1"));
        Assertions.assertTrue(createEx.getMessage().contains("not a base table"),
                createEx.getMessage());

        // Creating gp_mv2 with an ineffective grandparent entry in excluded_trigger_tables succeeds
        createMvByNereids("CREATE MATERIALIZED VIEW nested_ivm_direct_base.gp_mv2\n"
                + " BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL\n"
                + " DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                + " PROPERTIES ('replication_num' = '1',"
                + " 'excluded_trigger_tables' = 'gp_base')\n"
                + " AS SELECT k1, v1 FROM gp_mv1");
        MTMV gpMv2 = (MTMV) db.getTableOrMetaException("gp_mv2");
        String gpBaseStream = ivmStreamName(db, gpMv2.getId(), "gp_base");
        String gpMv1Stream = ivmStreamName(db, gpMv2.getId(), "gp_mv1");
        Assertions.assertNull(db.getTableNullable(gpBaseStream));
        Assertions.assertNotNull(db.getTableNullable(gpMv1Stream));

        // Altering gp_mv2 with grandparent table gp_base in ivm_partition_window_limit must be rejected
        AnalysisException alterBadEx = Assertions.assertThrows(AnalysisException.class, () -> alterMv(
                "ALTER MATERIALIZED VIEW nested_ivm_direct_base.gp_mv2"
                        + " SET ('ivm_partition_window_limit' = 'gp_base:1')"));
        Assertions.assertTrue(alterBadEx.getMessage().contains("not a base table"),
                alterBadEx.getMessage());

        // Altering gp_mv2 with direct parent gp_mv1 succeeds
        alterMv("ALTER MATERIALIZED VIEW nested_ivm_direct_base.gp_mv2"
                + " SET ('ivm_partition_window_limit' = 'gp_mv1:1')");

        // Clearing an ineffective grandparent entry from excluded_trigger_tables must not mark gp_mv2 SCHEMA_CHANGE
        gpMv2.getStatus().setState(MTMVState.NORMAL);
        alterMv("ALTER MATERIALIZED VIEW nested_ivm_direct_base.gp_mv2"
                + " SET ('excluded_trigger_tables' = '')");
        Assertions.assertEquals(MTMVState.NORMAL, gpMv2.getStatus().getState());
        Assertions.assertNull(db.getTableNullable(gpBaseStream));
        Assertions.assertNotNull(db.getTableNullable(gpMv1Stream));

        // COMPLETE refresh stream reconciliation must not provision the cleared grandparent stream either
        Deencapsulation.invoke(new MTMVTask(gpMv2, gpMv2.getRelation(),
                new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL)), "reconcileIvmStreams", connectContext);
        Assertions.assertNull(db.getTableNullable(gpBaseStream));
        Assertions.assertNotNull(db.getTableNullable(gpMv1Stream));

        // Clearing a legacy grandparent entry from ivm_partition_window_limit must not mark gp_mv2 SCHEMA_CHANGE
        gpMv2.getMvProperties().put("ivm_partition_window_limit", "gp_base:1");
        alterMv("ALTER MATERIALIZED VIEW nested_ivm_direct_base.gp_mv2"
                + " SET ('ivm_partition_window_limit' = '')");
        Assertions.assertEquals(MTMVState.NORMAL, gpMv2.getStatus().getState());

        // Widening direct parent gp_mv1 in ivm_partition_window_limit must still mark gp_mv2 SCHEMA_CHANGE
        alterMv("ALTER MATERIALIZED VIEW nested_ivm_direct_base.gp_mv2"
                + " SET ('ivm_partition_window_limit' = 'gp_mv1:1')");
        gpMv2.getStatus().setState(MTMVState.NORMAL);
        alterMv("ALTER MATERIALIZED VIEW nested_ivm_direct_base.gp_mv2"
                + " SET ('ivm_partition_window_limit' = '')");
        Assertions.assertEquals(MTMVState.SCHEMA_CHANGE, gpMv2.getStatus().getState());
    }

    @Test
    public void testAlterIvmUseFullKeysRejected() throws Exception {
        createDatabaseAndUse("alter_ivm_full_keys");
        createTable("CREATE TABLE alter_ivm_full_keys.alt_base (k1 int, v1 int)\n"
                + "DUPLICATE KEY(k1)\n"
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                + "PROPERTIES ('replication_num' = '1')");
        createMvByNereids("CREATE MATERIALIZED VIEW alt_ivm_full_keys_mv\n"
                + " BUILD DEFERRED REFRESH COMPLETE ON MANUAL\n"
                + " DISTRIBUTED BY RANDOM BUCKETS 2\n"
                + " PROPERTIES ('replication_num' = '1')\n"
                + " AS SELECT k1, v1 FROM alt_base");
        AnalysisException exception = Assertions.assertThrows(AnalysisException.class, () -> alterMv(
                "ALTER MATERIALIZED VIEW alt_ivm_full_keys_mv"
                        + " SET ('ivm_use_full_keys' = 'true')"));
        Assertions.assertTrue(exception.getMessage().contains("cannot be altered"),
                exception.getMessage());
    }

    @Test
    public void testAlterIvmForceMowRejected() throws Exception {
        createDatabaseAndUse("alter_ivm_force_mow");
        createTable("CREATE TABLE alter_ivm_force_mow.alt_base (k1 int, v1 int)\n"
                + "DUPLICATE KEY(k1)\n"
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                + "PROPERTIES ('replication_num' = '1')");
        createMvByNereids("CREATE MATERIALIZED VIEW alt_ivm_force_mow_mv\n"
                + " BUILD DEFERRED REFRESH COMPLETE ON MANUAL\n"
                + " DISTRIBUTED BY RANDOM BUCKETS 2\n"
                + " PROPERTIES ('replication_num' = '1')\n"
                + " AS SELECT k1, v1 FROM alt_base");
        // Which model the MV is built on is fixed at creation, the way ivm_use_full_keys is: an ALTER must
        // report it rather than move the MV to a model its refresh would contradict.
        AnalysisException exception = Assertions.assertThrows(AnalysisException.class, () -> alterMv(
                "ALTER MATERIALIZED VIEW alt_ivm_force_mow_mv"
                        + " SET ('ivm_force_mow' = 'true')"));
        Assertions.assertTrue(exception.getMessage().contains("cannot be altered"),
                exception.getMessage());
    }

    @Test
    public void testAlterFromAutoToCompleteAllowed() throws Exception {
        createDatabaseAndUse("alter_test_auto_complete");
        createTable("CREATE TABLE alter_test_auto_complete.alt_base (k1 int, v1 int)\n"
                + "DUPLICATE KEY(k1)\n"
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                + "PROPERTIES ('replication_num' = '1')");
        createMvByNereids("CREATE MATERIALIZED VIEW alt_auto_mv_complete\n"
                + " BUILD DEFERRED REFRESH AUTO ON MANUAL\n"
                + " DISTRIBUTED BY RANDOM BUCKETS 2\n"
                + " PROPERTIES ('replication_num' = '1')\n"
                + " AS SELECT k1, v1 FROM alt_base");
        alterMv("ALTER MATERIALIZED VIEW alt_auto_mv_complete\n"
                + " REFRESH COMPLETE ON MANUAL");
    }

    @Test
    public void testAlterFromAutoToIncrementalRejected() throws Exception {
        createDatabaseAndUse("alter_test5");
        createTable("CREATE TABLE alter_test5.alt_base5 (k1 int, v1 int)\n"
                + "DUPLICATE KEY(k1)\n"
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                + "PROPERTIES ('replication_num' = '1')");
        createMvByNereids("CREATE MATERIALIZED VIEW alt_auto_mv5\n"
                + " BUILD DEFERRED REFRESH AUTO ON MANUAL\n"
                + " DISTRIBUTED BY RANDOM BUCKETS 2\n"
                + " PROPERTIES ('replication_num' = '1')\n"
                + " AS SELECT k1, v1 FROM alt_base5");
        Exception ex = Assertions.assertThrows(Exception.class,
                () -> alterMv("ALTER MATERIALIZED VIEW alt_auto_mv5\n"
                        + " REFRESH INCREMENTAL ON MANUAL"));
        Assertions.assertTrue(ex.getMessage().contains("Cannot ALTER refresh method to INCREMENTAL"),
                "unexpected message: " + ex.getMessage());
    }

    @Test
    public void testAlterAutoFallbackPersistsFallbackFlag() throws Exception {
        createDatabaseAndUse("alter_test_auto_fallback");
        createTable("CREATE TABLE alter_test_auto_fallback.alt_base (k1 int, v1 int)\n"
                + "DUPLICATE KEY(k1)\n"
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                + "PROPERTIES ('replication_num' = '1')");
        createMvByNereids("CREATE MATERIALIZED VIEW alt_auto_fallback_mv\n"
                + " BUILD DEFERRED REFRESH COMPLETE ON MANUAL\n"
                + " DISTRIBUTED BY RANDOM BUCKETS 2\n"
                + " PROPERTIES ('replication_num' = '1')\n"
                + " AS SELECT k1, v1 FROM alt_base");

        alterMv("ALTER MATERIALIZED VIEW alt_auto_fallback_mv REFRESH AUTO FALLBACK ON MANUAL");

        MTMV mtmv = (MTMV) Env.getCurrentInternalCatalog()
                .getDb("alter_test_auto_fallback").get()
                .getTableOrMetaException("alt_auto_fallback_mv");
        Assertions.assertEquals(RefreshMethod.AUTO, mtmv.getRefreshInfo().getRefreshMethod());
        Assertions.assertTrue(mtmv.getRefreshInfo().allowFallback());
    }

    @Test
    public void testAlterNonPartitionMvToPartitionsFallbackRejected() throws Exception {
        createDatabaseAndUse("alter_test_partitions_fallback");
        createTable("CREATE TABLE alter_test_partitions_fallback.alt_base (k1 int, v1 int)\n"
                + "DUPLICATE KEY(k1)\n"
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                + "PROPERTIES ('replication_num' = '1')");
        createMvByNereids("CREATE MATERIALIZED VIEW alt_partitions_fallback_mv\n"
                + " BUILD DEFERRED REFRESH AUTO ON MANUAL\n"
                + " DISTRIBUTED BY RANDOM BUCKETS 2\n"
                + " PROPERTIES ('replication_num' = '1')\n"
                + " AS SELECT k1, v1 FROM alt_base");

        Exception ex = Assertions.assertThrows(Exception.class,
                () -> alterMv("ALTER MATERIALIZED VIEW alt_partitions_fallback_mv "
                        + "REFRESH PARTITIONS FALLBACK ON MANUAL"));
        Assertions.assertTrue(ex.getMessage().contains("Cannot ALTER refresh method to PARTITIONS"),
                "unexpected message: " + ex.getMessage());
    }

    @Test
    public void testAlterIvmInfoPersistence() throws Exception {
        Config.enable_table_stream = true;
        createDatabaseAndUse("alter_ivm_test");
        createTableWithChangelog("CREATE TABLE alter_ivm_test.ivm_base (k1 int, v1 int)\n"
                + "DUPLICATE KEY(k1)\n"
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                + "PROPERTIES ('replication_num' = '1', 'changelog.enable' = 'true')");
        createMvByNereids("CREATE MATERIALIZED VIEW ivm_alter_mv\n"
                + " BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL\n"
                + " DISTRIBUTED BY RANDOM BUCKETS 2\n"
                + " PROPERTIES ('ivm_force_mow' = 'true', 'replication_num' = '1')\n"
                + " AS SELECT k1, v1 FROM ivm_base");

        MTMV mtmv = (MTMV) Env.getCurrentInternalCatalog()
                .getDb("alter_ivm_test").get()
                .getTableOrMetaException("ivm_alter_mv");

        IvmInfo initialInfo = mtmv.getIvmInfo();
        Assertions.assertNull(initialInfo.getPlanSignature());

        IvmInfo newInfo = new IvmInfo(initialInfo);
        newInfo.setPlanSignature("sig-1");

        TableNameInfo tableName = new TableNameInfo(mtmv.getQualifiedDbName(), mtmv.getName());
        AlterMTMV replayAlter = new AlterMTMV(tableName, MTMVAlterOpType.ALTER_IVM_INFO);
        replayAlter.setIvmInfo(newInfo);
        long schemaChangeVersion = mtmv.getSchemaChangeVersion();
        Env.getCurrentEnv().getAlterInstance().processAlterMTMV(replayAlter, true);

        IvmInfo updatedInfo = mtmv.getIvmInfo();
        Assertions.assertEquals("sig-1", updatedInfo.getPlanSignature());
        Assertions.assertEquals(schemaChangeVersion, mtmv.getSchemaChangeVersion());
    }

    @Test
    public void testReplayAlterPartitionStates() throws Exception {
        Config.enable_table_stream = true;
        createDatabaseAndUse("alter_partition_states_test");
        createTableWithChangelog("CREATE TABLE alter_partition_states_test.states_base (k1 int, v1 int)\n"
                + "DUPLICATE KEY(k1)\n"
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                + "PROPERTIES ('replication_num' = '1', 'changelog.enable' = 'true')");
        createMvByNereids("CREATE MATERIALIZED VIEW states_mv\n"
                + " BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL\n"
                + " DISTRIBUTED BY RANDOM BUCKETS 2\n"
                + " PROPERTIES ('replication_num' = '1')\n"
                + " AS SELECT k1, v1 FROM states_base");

        MTMV mtmv = (MTMV) Env.getCurrentInternalCatalog()
                .getDb("alter_partition_states_test").get()
                .getTableOrMetaException("states_mv");
        String partitionName = mtmv.getPartitionNames().iterator().next();
        TableNameInfo tableName = new TableNameInfo(mtmv.getQualifiedDbName(), mtmv.getName());

        // A payload carrying state applies it. The live map keeps moving after the payload was taken,
        // and for a restart only the bytes in the journal matter, so both are driven here.
        MTMVPartitionState state = new MTMVPartitionState(0, 1);
        Map<String, MTMVPartitionState> states = new LinkedHashMap<>();
        states.put(partitionName, state);
        AlterMTMV withState = new AlterMTMV(tableName, MTMVAlterOpType.ALTER_PARTITION_STATES);
        withState.setPartitionStates(states);
        state.setLatestEpoch(7);
        // The MV starts without any state, so only the replayed payload can put it there.
        mtmv.alterPartitionStates(Map.of());

        replayFromJournal(withState);

        Map<String, MTMVPartitionState> applied = mtmv.getPartitionStates();
        Assertions.assertEquals(Set.of(partitionName), applied.keySet());
        Assertions.assertEquals(0, applied.get(partitionName).getRefreshEpoch());
        Assertions.assertEquals(1, applied.get(partitionName).getLatestEpoch());

        // An explicit empty map empties the states.
        AlterMTMV empty = new AlterMTMV(tableName, MTMVAlterOpType.ALTER_PARTITION_STATES);
        empty.setPartitionStates(Map.of());
        Assertions.assertTrue(new String(journalBytes(empty), StandardCharsets.UTF_8).contains("\"pst\""),
                "the state member should be written under its serialized name");

        replayFromJournal(empty);

        Assertions.assertTrue(mtmv.getPartitionStates().isEmpty());

        // A payload written before the member existed leaves the states alone instead of clearing them.
        mtmv.alterPartitionStates(Map.of(partitionName, new MTMVPartitionState(4, 6)));
        JsonObject legacy = JsonParser.parseString(GsonUtils.GSON.toJson(withState)).getAsJsonObject();
        Assertions.assertNotNull(legacy.remove("pst"));

        replayFromJournal(GsonUtils.GSON.fromJson(legacy.toString(), AlterMTMV.class));

        MTMVPartitionState kept = mtmv.getPartitionStates().get(partitionName);
        Assertions.assertEquals(4, kept.getRefreshEpoch());
        Assertions.assertEquals(6, kept.getLatestEpoch());
    }

    /** The bytes the edit log writes for an alter record. */
    private static byte[] journalBytes(AlterMTMV alter) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            alter.write(out);
        }
        return bytes.toByteArray();
    }

    /** Replays an alter record the way a restart does: from what the journal wrote, not from memory. */
    @Test
    public void testReplayAlterPartitionStatesRemovesSnapshots() throws Exception {
        Config.enable_table_stream = true;
        createDatabaseAndUse("alter_partition_states_snapshot_test");
        createTableWithChangelog("CREATE TABLE alter_partition_states_snapshot_test.states_base (k1 int, v1 int)\n"
                + "DUPLICATE KEY(k1)\n"
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                + "PROPERTIES ('replication_num' = '1', 'changelog.enable' = 'true')");
        createMvByNereids("CREATE MATERIALIZED VIEW states_snapshot_mv\n"
                + " BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL\n"
                + " DISTRIBUTED BY RANDOM BUCKETS 2\n"
                + " PROPERTIES ('replication_num' = '1')\n"
                + " AS SELECT k1, v1 FROM states_base");

        MTMV mtmv = (MTMV) Env.getCurrentInternalCatalog()
                .getDb("alter_partition_states_snapshot_test").get()
                .getTableOrMetaException("states_snapshot_mv");
        String partitionName = mtmv.getPartitionNames().iterator().next();
        mtmv.getRefreshSnapshot().updateSnapshots(
                Maps.newHashMap(Map.of(partitionName, new MTMVRefreshPartitionSnapshot())),
                Sets.newHashSet(partitionName));
        Assertions.assertEquals(Sets.newHashSet(partitionName),
                mtmv.getRefreshSnapshot().getPartitionSnapshots().keySet());

        // The invalidation journaled the raised requirement and the snapshot it dropped together, so a
        // replay has to apply both: a reader that saw the requirement while the snapshot was still there
        // could let a transparent rewrite serve rows the rebuild has to replace.
        AlterMTMV payload = new AlterMTMV(
                new TableNameInfo(mtmv.getQualifiedDbName(), mtmv.getName()),
                MTMVAlterOpType.ALTER_PARTITION_STATES);
        payload.setPartitionStates(Map.of(partitionName, new MTMVPartitionState(1, 2)));
        payload.setRemovedSnapshotPartitions(Sets.newHashSet(partitionName));

        replayFromJournal(payload);

        Assertions.assertEquals(2, mtmv.getPartitionStates().get(partitionName).getLatestEpoch());
        Assertions.assertTrue(mtmv.getRefreshSnapshot().getPartitionSnapshots().isEmpty());
    }

    @Test
    public void testReplayIvmTaskResultAfterRename() throws Exception {
        createDatabaseAndUse("ivm_rename_replay_test");
        createTableWithChangelog("CREATE TABLE rename_base (k1 int, v1 int) "
                + "DUPLICATE KEY(k1) DISTRIBUTED BY HASH(k1) BUCKETS 1 "
                + "PROPERTIES ('replication_num' = '1', 'changelog.enable' = 'true')");
        String createMv = "CREATE MATERIALIZED VIEW ivm_old_name "
                + "BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL DISTRIBUTED BY RANDOM BUCKETS 1 "
                + "PROPERTIES ('replication_num' = '1') AS SELECT k1, v1 FROM rename_base";
        createMvByNereids(createMv);
        Database db = Env.getCurrentInternalCatalog().getDbOrDdlException("ivm_rename_replay_test");
        MTMV mv = (MTMV) db.getTableOrMetaException("ivm_old_name");
        AlterMTMV oldNameResult = failedIvmTaskResult(db.getId(), mv, 1);
        alterMv("ALTER MATERIALIZED VIEW ivm_old_name RENAME ivm_new_name");

        // The old name no longer resolves. A later result must still advance the summary.
        replayFromJournal(oldNameResult);
        Assertions.assertEquals(0L, mv.getIvmRefreshMetricValues().failedTaskCount());

        replayFromJournal(failedIvmTaskResult(db.getId(), mv, 2));
        Assertions.assertEquals("ivm_new_name", mv.getName());
        Assertions.assertEquals(1L, mv.getIvmRefreshMetricValues().failedTaskCount());
        Assertions.assertEquals(1, mv.getIvmRefreshMetricValues().consecutiveFailures());

        createMvByNereids(createMv);
        MTMV replacement = (MTMV) db.getTableOrMetaException("ivm_old_name");
        Assertions.assertNotEquals(mv.getId(), replacement.getId());
        replayFromJournal(oldNameResult);
        Assertions.assertEquals(0L, replacement.getIvmRefreshMetricValues().failedTaskCount());

        // A late live result addressed by the reused name must not get a sequence from this MV.
        oldNameResult.getTask().setIvmSummarySeq(0);
        Env.getCurrentEnv().getAlterInstance().processAlterMTMV(oldNameResult, false);
        Assertions.assertEquals(0L, oldNameResult.getTask().getIvmSummarySeq());
        replayFromJournal(oldNameResult);
        Assertions.assertEquals(0, replacement.getIvmRefreshMetricValues().consecutiveFailures());

        replayFromJournal(failedIvmTaskResult(db.getId(), replacement, 1));
        Assertions.assertEquals(1L, replacement.getIvmRefreshMetricValues().failedTaskCount());
    }

    private static AlterMTMV failedIvmTaskResult(long dbId, MTMV mv, long seq) {
        AlterMTMV result = new AlterMTMV(new TableNameInfo(mv.getQualifiedDbName(), mv.getName()),
                MTMVAlterOpType.ADD_TASK);
        MTMVTask task = new MTMVTask(dbId, mv.getId(), MTMVTaskContext.forMvDefault(MTMVTaskTriggerMode.SYSTEM));
        task.setStatus(TaskStatus.FAILED);
        task.setStartTimeMs(1_000L);
        task.setFinishTimeMs(2_000L);
        task.setIvmSummarySeq(seq);
        result.setTask(task);
        result.setRelation(mv.getRelation());
        result.setPartitionSnapshots(Map.of());
        return result;
    }

    private static void replayFromJournal(AlterMTMV alter) throws Exception {
        AlterMTMV replayed;
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(journalBytes(alter)))) {
            replayed = AlterMTMV.read(in);
        }
        Env.getCurrentEnv().getAlterInstance().processAlterMTMV(replayed, true);
    }

    @Test
    public void testCreateIncrementalMtmvAutoCreatesStream() throws Exception {
        createDatabaseAndUse("stream_test");
        createTableWithChangelog("CREATE TABLE stream_test.stream_base (k1 int, v1 int)\n"
                + "UNIQUE KEY(k1)\n"
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                + "PROPERTIES ('replication_num' = '1', 'enable_unique_key_merge_on_write' = 'true',"
                + " 'changelog.enable' = 'true', 'changelog.need_historical_value' = 'true')");
        createMvByNereids("CREATE MATERIALIZED VIEW stream_mv\n"
                + " BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL\n"
                + " DISTRIBUTED BY RANDOM BUCKETS 2\n"
                + " PROPERTIES ('replication_num' = '1')\n"
                + " AS SELECT k1, v1 FROM stream_base");

        // Verify the auto-created stream exists
        MTMV mtmv = (MTMV) Env.getCurrentInternalCatalog()
                .getDb("stream_test").get()
                .getTableOrMetaException("stream_mv");
        Database db = Env.getCurrentInternalCatalog().getDbOrDdlException("stream_test");
        String streamName = ivmStreamName(db, mtmv.getId(), "stream_base");
        org.apache.doris.catalog.TableIf streamTable = db.getTableOrMetaException(streamName);
        Assertions.assertNotNull(streamTable, "Stream should be auto-created for IVM base table");
        Assertions.assertTrue(streamTable instanceof org.apache.doris.catalog.stream.OlapTableStream,
                "Should be an OlapTableStream");
    }

    @Test
    public void testReplaceIvmWithoutSwapRemovesOldStreams() throws Exception {
        createDatabaseAndUse("ivm_replace_stream_test");
        createIvmBaseAndMv("ivm_replace_stream_test", "replace_old_base", "replace_old_mv");
        createIvmBaseAndMv("ivm_replace_stream_test", "replace_new_base", "replace_new_mv");

        Database db = Env.getCurrentInternalCatalog().getDbOrDdlException("ivm_replace_stream_test");
        MTMV oldMtmv = (MTMV) db.getTableOrMetaException("replace_old_mv");
        MTMV newMtmv = (MTMV) db.getTableOrMetaException("replace_new_mv");
        String oldStreamName = ivmStreamName(db, oldMtmv.getId(), "replace_old_base");
        String newStreamName = ivmStreamName(db, newMtmv.getId(), "replace_new_base");
        long oldStreamId = db.getTableOrMetaException(oldStreamName).getId();
        long newStreamId = db.getTableOrMetaException(newStreamName).getId();

        alterMv("ALTER MATERIALIZED VIEW replace_old_mv REPLACE WITH MATERIALIZED VIEW replace_new_mv "
                + "PROPERTIES ('swap' = 'false')");

        Assertions.assertNull(db.getTableNullable(oldStreamName));
        Assertions.assertFalse(Env.getCurrentEnv().getTableStreamManager().getTableStreamIds(db)
                .contains(oldStreamId));
        Assertions.assertNotNull(db.getTableNullable(newStreamName));
        Assertions.assertTrue(Env.getCurrentEnv().getTableStreamManager().getTableStreamIds(db)
                .contains(newStreamId));
        Assertions.assertEquals(newMtmv.getId(), db.getTableOrMetaException("replace_old_mv").getId());
        Assertions.assertNull(db.getTableNullable("replace_new_mv"));
    }

    @Test
    public void testReplayReplaceIvmWithoutSwapRemovesOldStreams() throws Exception {
        createDatabaseAndUse("ivm_replay_replace_stream_test");
        createIvmBaseAndMv("ivm_replay_replace_stream_test", "replay_old_base", "replay_old_mv");
        createIvmBaseAndMv("ivm_replay_replace_stream_test", "replay_new_base", "replay_new_mv");

        Database db = Env.getCurrentInternalCatalog().getDbOrDdlException("ivm_replay_replace_stream_test");
        MTMV oldMtmv = (MTMV) db.getTableOrMetaException("replay_old_mv");
        MTMV newMtmv = (MTMV) db.getTableOrMetaException("replay_new_mv");
        String oldStreamName = ivmStreamName(db, oldMtmv.getId(), "replay_old_base");
        String newStreamName = ivmStreamName(db, newMtmv.getId(), "replay_new_base");
        long oldStreamId = db.getTableOrMetaException(oldStreamName).getId();
        long newStreamId = db.getTableOrMetaException(newStreamName).getId();
        ReplaceTableOperationLog log = new ReplaceTableOperationLog(db.getId(), oldMtmv.getId(),
                oldMtmv.getName(), newMtmv.getId(), newMtmv.getName(), false, true);

        Env.getCurrentEnv().getAlterInstance().replayReplaceTable(log);

        Assertions.assertNull(db.getTableNullable(oldStreamName));
        Assertions.assertFalse(Env.getCurrentEnv().getTableStreamManager().getTableStreamIds(db)
                .contains(oldStreamId));
        Assertions.assertNotNull(db.getTableNullable(newStreamName));
        Assertions.assertTrue(Env.getCurrentEnv().getTableStreamManager().getTableStreamIds(db)
                .contains(newStreamId));
    }

    @Test
    public void testReplaceIvmWithSwapKeepsBothStreams() throws Exception {
        createDatabaseAndUse("ivm_swap_replace_stream_test");
        createIvmBaseAndMv("ivm_swap_replace_stream_test", "swap_old_base", "swap_old_mv");
        createIvmBaseAndMv("ivm_swap_replace_stream_test", "swap_new_base", "swap_new_mv");

        Database db = Env.getCurrentInternalCatalog().getDbOrDdlException("ivm_swap_replace_stream_test");
        MTMV oldMtmv = (MTMV) db.getTableOrMetaException("swap_old_mv");
        MTMV newMtmv = (MTMV) db.getTableOrMetaException("swap_new_mv");
        String oldStreamName = ivmStreamName(db, oldMtmv.getId(), "swap_old_base");
        String newStreamName = ivmStreamName(db, newMtmv.getId(), "swap_new_base");
        long oldStreamId = db.getTableOrMetaException(oldStreamName).getId();
        long newStreamId = db.getTableOrMetaException(newStreamName).getId();

        alterMv("ALTER MATERIALIZED VIEW swap_old_mv REPLACE WITH MATERIALIZED VIEW swap_new_mv "
                + "PROPERTIES ('swap' = 'true')");

        Assertions.assertNotNull(db.getTableNullable(oldStreamName));
        Assertions.assertNotNull(db.getTableNullable(newStreamName));
        Assertions.assertTrue(Env.getCurrentEnv().getTableStreamManager().getTableStreamIds(db)
                .contains(oldStreamId));
        Assertions.assertTrue(Env.getCurrentEnv().getTableStreamManager().getTableStreamIds(db)
                .contains(newStreamId));
    }

    private void createIvmBaseAndMv(String dbName, String baseTableName, String mvName) throws Exception {
        createTableWithChangelog("CREATE TABLE " + dbName + "." + baseTableName + " (k1 int, v1 int)\n"
                + "DUPLICATE KEY(k1)\n"
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                + "PROPERTIES ('replication_num' = '1', 'changelog.enable' = 'true')");
        createMvByNereids("CREATE MATERIALIZED VIEW " + dbName + "." + mvName + "\n"
                + " BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL\n"
                + " DISTRIBUTED BY RANDOM BUCKETS 2\n"
                + " PROPERTIES ('replication_num' = '1')\n"
                + " AS SELECT k1, v1 FROM " + dbName + "." + baseTableName);
    }

    private String ivmStreamName(Database db, long mvId, String baseTableName) throws Exception {
        return IvmUtil.streamName(mvId, db.getTableOrMetaException(baseTableName).getFullQualifiers());
    }

    @Test
    public void testCreateIncrementalMtmvExcludeTriggerTableSkipsStream() throws Exception {
        createDatabaseAndUse("stream_excl_test");
        createTableWithChangelog("CREATE TABLE stream_excl_test.excl_base1 (k1 int, v1 int)\n"
                + "UNIQUE KEY(k1)\n"
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                + "PROPERTIES ('replication_num' = '1', 'enable_unique_key_merge_on_write' = 'true',"
                + " 'changelog.enable' = 'true', 'changelog.need_historical_value' = 'true')");
        createTableWithChangelog("CREATE TABLE stream_excl_test.excl_base2 (k1 int, v1 int)\n"
                + "UNIQUE KEY(k1)\n"
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                + "PROPERTIES ('replication_num' = '1', 'enable_unique_key_merge_on_write' = 'true',"
                + " 'changelog.enable' = 'true', 'changelog.need_historical_value' = 'true')");
        createMvByNereids("CREATE MATERIALIZED VIEW excl_stream_mv\n"
                + " BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL\n"
                + " DISTRIBUTED BY RANDOM BUCKETS 2\n"
                + " PROPERTIES ('replication_num' = '1',\n"
                + "   'excluded_trigger_tables' = 'excl_base1')\n"
                + " AS SELECT k1, v1 FROM excl_base1 UNION ALL SELECT k1, v1 FROM excl_base2");

        MTMV mtmv = (MTMV) Env.getCurrentInternalCatalog()
                .getDb("stream_excl_test").get()
                .getTableOrMetaException("excl_stream_mv");
        Database db = Env.getCurrentInternalCatalog().getDbOrDdlException("stream_excl_test");

        // excl_base1 is excluded → no stream should be created
        String excludedStreamName = ivmStreamName(db, mtmv.getId(), "excl_base1");
        Assertions.assertThrows(Exception.class,
                () -> Env.getCurrentInternalCatalog()
                        .getDb("stream_excl_test").get()
                        .getTableOrMetaException(excludedStreamName),
                "Excluded table should NOT have a stream auto-created");

        // excl_base2 is NOT excluded → stream should exist
        String includedStreamName = ivmStreamName(db, mtmv.getId(), "excl_base2");
        org.apache.doris.catalog.TableIf includedStream = Env.getCurrentInternalCatalog()
                .getDb("stream_excl_test").get()
                .getTableOrMetaException(includedStreamName);
        Assertions.assertNotNull(includedStream, "Non-excluded table should have a stream auto-created");
    }

    @Test
    public void testAlterIvmExcludedTriggerTablesAllowsEquivalentScopeChanges() throws Exception {
        createDatabaseAndUse("alter_ivm_excluded_trigger_test");
        createTableWithChangelog("CREATE TABLE alter_ivm_excluded_trigger_test.ivm_base (k1 int, v1 int)\n"
                + "DUPLICATE KEY(k1)\n"
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                + "PROPERTIES ('replication_num' = '1', 'changelog.enable' = 'true')");
        createMvByNereids("CREATE MATERIALIZED VIEW ivm_excluded_mv\n"
                + " BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL\n"
                + " DISTRIBUTED BY RANDOM BUCKETS 2\n"
                + " PROPERTIES ('replication_num' = '1',"
                + " 'excluded_trigger_tables' = 'alter_ivm_excluded_trigger_test.ivm_base')\n"
                + " AS SELECT k1, v1 FROM ivm_base");
        MTMV mtmv = (MTMV) Env.getCurrentInternalCatalog()
                .getDb("alter_ivm_excluded_trigger_test").get()
                .getTableOrMetaException("ivm_excluded_mv");
        Database db = Env.getCurrentInternalCatalog().getDbOrDdlException("alter_ivm_excluded_trigger_test");

        alterMv("ALTER MATERIALIZED VIEW ivm_excluded_mv\n"
                + " SET ('excluded_trigger_tables' = 'ivm_base')");

        alterMv("ALTER MATERIALIZED VIEW ivm_excluded_mv\n"
                + " SET ('excluded_trigger_tables' = 'alter_ivm_excluded_trigger_test.ivm_base')");

        String streamName = ivmStreamName(db, mtmv.getId(), "ivm_base");
        Assertions.assertFalse(Env.getCurrentInternalCatalog()
                .getDb("alter_ivm_excluded_trigger_test").get().getTable(streamName).isPresent());
    }

    @Test
    public void testAlterIvmExcludedTriggerKeepsStreamOwnedByAnotherBaseTable() throws Exception {
        createDatabaseAndUse("alter_ivm_stream_owner_test");
        createTableWithChangelog("CREATE TABLE owner_base1 (k1 int, v1 int) UNIQUE KEY(k1) "
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1 "
                + "PROPERTIES ('replication_num' = '1', 'enable_unique_key_merge_on_write' = 'true', "
                + "'changelog.enable' = 'true', "
                + "'changelog.need_historical_value' = 'true')");
        createTableWithChangelog("CREATE TABLE owner_base2 (k1 int, v1 int) UNIQUE KEY(k1) "
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1 "
                + "PROPERTIES ('replication_num' = '1', 'enable_unique_key_merge_on_write' = 'true', "
                + "'changelog.enable' = 'true', "
                + "'changelog.need_historical_value' = 'true')");
        createMvByNereids("CREATE MATERIALIZED VIEW owner_mv "
                + "BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL "
                + "DISTRIBUTED BY RANDOM BUCKETS 2 PROPERTIES ('replication_num' = '1') "
                + "AS SELECT k1, v1 FROM owner_base1");

        Database db = Env.getCurrentInternalCatalog().getDbOrDdlException("alter_ivm_stream_owner_test");
        MTMV mtmv = (MTMV) db.getTableOrMetaException("owner_mv");
        String streamName = ivmStreamName(db, mtmv.getId(), "owner_base1");
        Env.getCurrentInternalCatalog().dropTableWithoutCheck(
                db, (Table) db.getTableOrMetaException(streamName), false, true);
        createTable("CREATE STREAM " + streamName + " ON TABLE owner_base2 "
                + "PROPERTIES ('type' = 'min_delta', 'show_initial_rows' = 'true')");
        Table conflictingStream = (Table) db.getTableOrMetaException(streamName);

        alterMv("ALTER MATERIALIZED VIEW owner_mv SET ('excluded_trigger_tables' = 'owner_base1')");
        Assertions.assertSame(conflictingStream, db.getTableOrMetaException(streamName));
    }

    @Test
    public void testAlterIvmExcludedTriggerTablesCreateStreamFailureCompensatesAndFails() throws Exception {
        createDatabaseAndUse("alter_ivm_excl_create_fail_test");
        createTableWithChangelog("CREATE TABLE excl_fail_base1 (k1 int, v1 int) UNIQUE KEY(k1) "
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1 "
                + "PROPERTIES ('replication_num' = '1', 'enable_unique_key_merge_on_write' = 'true', "
                + "'changelog.enable' = 'true', "
                + "'changelog.need_historical_value' = 'true')");
        createTableWithChangelog("CREATE TABLE excl_fail_base2 (k1 int, v1 int) UNIQUE KEY(k1) "
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1 "
                + "PROPERTIES ('replication_num' = '1', 'enable_unique_key_merge_on_write' = 'true', "
                + "'changelog.enable' = 'true', "
                + "'changelog.need_historical_value' = 'true')");
        createMvByNereids("CREATE MATERIALIZED VIEW excl_create_fail_mv\n"
                + " BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL\n"
                + " DISTRIBUTED BY RANDOM BUCKETS 2\n"
                + " PROPERTIES ('replication_num' = '1',\n"
                + "   'excluded_trigger_tables' = 'excl_fail_base1, excl_fail_base2')\n"
                + " AS SELECT k1, v1 FROM excl_fail_base1 UNION ALL SELECT k1, v1 FROM excl_fail_base2");

        Database db = Env.getCurrentInternalCatalog().getDbOrDdlException("alter_ivm_excl_create_fail_test");
        MTMV mtmv = (MTMV) db.getTableOrMetaException("excl_create_fail_mv");
        String stream1 = ivmStreamName(db, mtmv.getId(), "excl_fail_base1");
        String stream2 = ivmStreamName(db, mtmv.getId(), "excl_fail_base2");
        Assertions.assertFalse(db.getTable(stream1).isPresent());
        Assertions.assertFalse(db.getTable(stream2).isPresent());

        boolean originEnableDebugPoints = Config.enable_debug_points;
        try {
            Config.enable_debug_points = true;
            DebugPointUtil.clearDebugPoints();
            // Allow the first stream create to succeed and fail the second one (the count
            // makes this independent of the base-table iteration order), so the
            // compensation must drop the first stream again.
            DebugPointUtil.addDebugPointWithValue(
                    Alter.DEBUG_POINT_CREATE_EXCLUDED_STREAM_FAIL, "1");
            Exception exception = Assertions.assertThrows(Exception.class,
                    () -> alterMv("ALTER MATERIALIZED VIEW excl_create_fail_mv\n"
                            + " SET ('excluded_trigger_tables' = '')"));
            Assertions.assertTrue(exception.getMessage().contains("debug point"),
                    "unexpected error message: " + exception.getMessage());
        } finally {
            DebugPointUtil.clearDebugPoints();
            Config.enable_debug_points = originEnableDebugPoints;
        }

        // Compensated: no stream remains and the property still excludes both tables.
        Assertions.assertFalse(db.getTable(stream1).isPresent(),
                "compensation must drop the stream created before the failing one");
        Assertions.assertFalse(db.getTable(stream2).isPresent());
        Assertions.assertEquals(2, mtmv.getExcludedTriggerTables().size());
    }

    @Test
    public void testAlterIvmExcludedTriggerTablesDropStreamFailureIsBestEffort() throws Exception {
        createDatabaseAndUse("alter_ivm_excl_drop_fail_test");
        createTableWithChangelog("CREATE TABLE excl_drop_base1 (k1 int, v1 int) UNIQUE KEY(k1) "
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1 "
                + "PROPERTIES ('replication_num' = '1', 'enable_unique_key_merge_on_write' = 'true', "
                + "'changelog.enable' = 'true', "
                + "'changelog.need_historical_value' = 'true')");
        createTableWithChangelog("CREATE TABLE excl_drop_base2 (k1 int, v1 int) UNIQUE KEY(k1) "
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1 "
                + "PROPERTIES ('replication_num' = '1', 'enable_unique_key_merge_on_write' = 'true', "
                + "'changelog.enable' = 'true', "
                + "'changelog.need_historical_value' = 'true')");
        createMvByNereids("CREATE MATERIALIZED VIEW excl_drop_fail_mv\n"
                + " BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL\n"
                + " DISTRIBUTED BY RANDOM BUCKETS 2\n"
                + " PROPERTIES ('replication_num' = '1')\n"
                + " AS SELECT k1, v1 FROM excl_drop_base1 UNION ALL SELECT k1, v1 FROM excl_drop_base2");

        Database db = Env.getCurrentInternalCatalog().getDbOrDdlException("alter_ivm_excl_drop_fail_test");
        MTMV mtmv = (MTMV) db.getTableOrMetaException("excl_drop_fail_mv");
        String stream1 = ivmStreamName(db, mtmv.getId(), "excl_drop_base1");
        String stream2 = ivmStreamName(db, mtmv.getId(), "excl_drop_base2");
        Assertions.assertTrue(db.getTable(stream1).isPresent());
        Assertions.assertTrue(db.getTable(stream2).isPresent());

        boolean originEnableDebugPoints = Config.enable_debug_points;
        try {
            Config.enable_debug_points = true;
            DebugPointUtil.clearDebugPoints();
            // Both bases join the excluded set; allow one stream drop to succeed and fail
            // the next one (the count makes this independent of the base-table iteration
            // order). The property is already applied and the ALTER must still succeed:
            // exactly one of the two now-unused streams leaks.
            DebugPointUtil.addDebugPointWithValue(
                    Alter.DEBUG_POINT_DROP_EXCLUDED_STREAM_FAIL, "1");
            alterMv("ALTER MATERIALIZED VIEW excl_drop_fail_mv\n"
                    + " SET ('excluded_trigger_tables' = 'excl_drop_base1, excl_drop_base2')");
        } finally {
            DebugPointUtil.clearDebugPoints();
            Config.enable_debug_points = originEnableDebugPoints;
        }

        Assertions.assertEquals(2, mtmv.getExcludedTriggerTables().size());
        boolean stream1Present = db.getTable(stream1).isPresent();
        boolean stream2Present = db.getTable(stream2).isPresent();
        Assertions.assertEquals(1, (stream1Present ? 1 : 0) + (stream2Present ? 1 : 0),
                "exactly one stream drop must have failed and leaked");
    }
}
