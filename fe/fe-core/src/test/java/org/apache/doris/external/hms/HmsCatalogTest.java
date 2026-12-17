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

package org.apache.doris.external.hms;

import org.apache.doris.analysis.TableScanParams;
import org.apache.doris.analysis.TableSnapshot;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.common.Config;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.datasource.CatalogMgr;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.datasource.SchemaCacheKey;
import org.apache.doris.datasource.hive.HMSExternalCatalog;
import org.apache.doris.datasource.hive.HMSExternalDatabase;
import org.apache.doris.datasource.hive.HMSExternalTable;
import org.apache.doris.datasource.hive.HMSExternalTable.DLAType;
import org.apache.doris.datasource.hive.HMSSchemaCacheValue;
import org.apache.doris.datasource.hive.HiveDlaTable;
import org.apache.doris.datasource.mvcc.EmptyMvccSnapshot;
import org.apache.doris.datasource.mvcc.MvccSnapshot;
import org.apache.doris.nereids.datasets.tpch.AnalyzeCheckTestBase;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.trees.plans.commands.CreateCatalogCommand;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.qe.SessionVariable;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import mockit.Expectations;
import mockit.Mocked;
import org.junit.Assert;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;

public class HmsCatalogTest extends AnalyzeCheckTestBase {
    private static final String HMS_CATALOG = "hms_ctl";
    private static final long NOW = System.currentTimeMillis();
    private Env env;
    private CatalogMgr mgr;

    @Mocked
    private HMSExternalTable tbl;
    @Mocked
    private HMSExternalTable view1;
    @Mocked
    private HMSExternalTable view2;
    @Mocked
    private HMSExternalTable view3;
    @Mocked
    private HMSExternalTable view4;

    @Override
    protected void runBeforeAll() throws Exception {
        FeConstants.runningUnitTest = true;
        Config.enable_query_hive_views = true;
        env = Env.getCurrentEnv();
        connectContext.setEnv(env);
        mgr = env.getCatalogMgr();

        // create hms catalog
        String createStmt = "create catalog hms_ctl "
                + "properties("
                + "'type' = 'hms', "
                + "'hive.metastore.uris' = 'thrift://192.168.0.1:9083');";

        NereidsParser nereidsParser = new NereidsParser();
        LogicalPlan logicalPlan = nereidsParser.parseSingle(createStmt);
        if (logicalPlan instanceof CreateCatalogCommand) {
            ((CreateCatalogCommand) logicalPlan).run(connectContext, null);
        }

        // create inner db and tbl for test
        mgr.getInternalCatalog().createDb("test", false, Maps.newHashMap());

        createTable("create table test.tbl1(\n"
                + "k1 int comment 'test column k1', "
                + "k2 int comment 'test column k2')  comment 'test table1' "
                + "distributed by hash(k1) buckets 1\n"
                + "properties(\"replication_num\" = \"1\");");
    }

    private void createDbAndTableForHmsCatalog(HMSExternalCatalog hmsCatalog) {
        Deencapsulation.setField(hmsCatalog, "initialized", true);
        Deencapsulation.setField(hmsCatalog, "objectCreated", true);
        Env.getCurrentEnv().getExtMetaCacheMgr().prepareCatalog(hmsCatalog.getId());

        List<Column> schema = Lists.newArrayList();
        schema.add(new Column("k1", PrimitiveType.INT));
        HMSSchemaCacheValue schemaCacheValue = new HMSSchemaCacheValue(schema, Lists.newArrayList());

        HMSExternalDatabase db = new HMSExternalDatabase(hmsCatalog, 10000, "hms_db", "hms_db");
        Deencapsulation.setField(db, "initialized", true);
        for (HMSExternalTable table : java.util.Arrays.asList(tbl, view1, view2, view3, view4)) {
            Deencapsulation.setField(table, "db", db);
            Deencapsulation.setField(table, "dlaTable", new HiveDlaTable(table));
        }

        Deencapsulation.setField(tbl, "objectCreated", true);
        Deencapsulation.setField(tbl, "updateTime", NOW);
        Deencapsulation.setField(tbl, "catalog", hmsCatalog);
        Deencapsulation.setField(tbl, "dbName", "hms_db");
        Deencapsulation.setField(tbl, "name", "hms_tbl");
        Deencapsulation.setField(tbl, "dlaType", DLAType.HIVE);
        long now = System.currentTimeMillis();
        new Expectations(tbl) {
            {
                tbl.getId();
                minTimes = 0;
                result = 10001;

                tbl.getName();
                minTimes = 0;
                result = "hms_tbl";

                tbl.getDbName();
                minTimes = 0;
                result = "hms_db";

                tbl.getFullSchema();
                minTimes = 0;
                result = schema;

                tbl.isSupportedHmsTable();
                minTimes = 0;
                result = true;

                tbl.isView();
                minTimes = 0;
                result = false;

                tbl.getType();
                minTimes = 0;
                result = TableIf.TableType.HMS_EXTERNAL_TABLE;

                tbl.getCatalog();
                minTimes = 0;
                result = hmsCatalog;

                tbl.getSchemaCacheValue();
                minTimes = 0;
                result = Optional.of(schemaCacheValue);

                tbl.initSchemaAndUpdateTime((SchemaCacheKey) any);
                minTimes = 0;
                result = Optional.of(schemaCacheValue);

                tbl.getDatabase();
                minTimes = 0;
                result = db;

                tbl.getDlaType();
                minTimes = 0;
                result = DLAType.HIVE;

                tbl.getNewestUpdateVersionOrTime();
                minTimes = 0;
                result = now;
            }
        };

        Deencapsulation.setField(view1, "objectCreated", true);
        Deencapsulation.setField(view1, "updateTime", NOW);
        Deencapsulation.setField(view1, "catalog", hmsCatalog);
        Deencapsulation.setField(view1, "dbName", "hms_db");
        Deencapsulation.setField(view1, "name", "hms_view1");
        Deencapsulation.setField(view1, "dlaType", DLAType.HIVE);

        new Expectations(view1) {
            {
                view1.getId();
                minTimes = 0;
                result = 10002;

                view1.getName();
                minTimes = 0;
                result = "hms_view1";

                view1.getDbName();
                minTimes = 0;
                result = "hms_db";

                view1.isView();
                minTimes = 0;
                result = true;

                view1.getCatalog();
                minTimes = 0;
                result = hmsCatalog;

                view1.getType();
                minTimes = 0;
                result = TableIf.TableType.HMS_EXTERNAL_TABLE;

                view1.getFullSchema();
                minTimes = 0;
                result = schema;

                view1.getViewText();
                minTimes = 0;
                result = "SELECT * FROM hms_db.hms_tbl";

                view1.isSupportedHmsTable();
                minTimes = 0;
                result = true;

                view1.getDatabase();
                minTimes = 0;
                result = db;
            }
        };

        Deencapsulation.setField(view2, "objectCreated", true);
        Deencapsulation.setField(view2, "updateTime", NOW);
        Deencapsulation.setField(view2, "catalog", hmsCatalog);
        Deencapsulation.setField(view2, "dbName", "hms_db");
        Deencapsulation.setField(view2, "name", "hms_view2");
        Deencapsulation.setField(view2, "dlaType", DLAType.HIVE);

        new Expectations(view2) {
            {

                view2.getId();
                minTimes = 0;
                result = 10003;

                view2.getName();
                minTimes = 0;
                result = "hms_view2";

                view2.getDbName();
                minTimes = 0;
                result = "hms_db";

                view2.getCatalog();
                minTimes = 0;
                result = hmsCatalog;

                view2.isView();
                minTimes = 0;
                result = true;

                view2.getType();
                minTimes = 0;
                result = TableIf.TableType.HMS_EXTERNAL_TABLE;

                view2.getFullSchema();
                minTimes = 0;
                result = schema;

                view2.getViewText();
                minTimes = 0;
                result = "SELECT * FROM (SELECT * FROM hms_db.hms_view1) t1";

                view2.isSupportedHmsTable();
                minTimes = 0;
                result = true;

                view2.getDatabase();
                minTimes = 0;
                result = db;
            }
        };

        Deencapsulation.setField(view3, "objectCreated", true);
        Deencapsulation.setField(view3, "updateTime", NOW);
        Deencapsulation.setField(view3, "catalog", hmsCatalog);
        Deencapsulation.setField(view3, "dbName", "hms_db");
        Deencapsulation.setField(view3, "name", "hms_view3");
        Deencapsulation.setField(view3, "dlaType", DLAType.HIVE);

        new Expectations(view3) {
            {

                view3.getId();
                minTimes = 0;
                result = 10004;

                view3.getName();
                minTimes = 0;
                result = "hms_view3";

                view3.getDbName();
                minTimes = 0;
                result = "hms_db";

                view3.getCatalog();
                minTimes = 0;
                result = hmsCatalog;

                view3.isView();
                minTimes = 0;
                result = true;

                view3.getType();
                minTimes = 0;
                result = TableIf.TableType.HMS_EXTERNAL_TABLE;

                view3.getFullSchema();
                minTimes = 0;
                result = schema;

                view3.getViewText();
                minTimes = 0;
                result = "SELECT * FROM hms_db.hms_view1 UNION ALL SELECT * FROM hms_db.hms_view2";

                view3.isSupportedHmsTable();
                minTimes = 0;
                result = true;

                view3.getDatabase();
                minTimes = 0;
                result = db;
            }
        };

        Deencapsulation.setField(view4, "objectCreated", true);
        Deencapsulation.setField(view4, "updateTime", NOW);
        Deencapsulation.setField(view4, "catalog", hmsCatalog);
        Deencapsulation.setField(view4, "dbName", "hms_db");
        Deencapsulation.setField(view4, "name", "hms_view4");
        Deencapsulation.setField(view4, "dlaType", DLAType.HIVE);

        new Expectations(view4) {
            {

                view4.getId();
                minTimes = 0;
                result = 10005;

                view4.getName();
                minTimes = 0;
                result = "hms_view4";

                view4.getDbName();
                minTimes = 0;
                result = "hms_db";

                view4.getCatalog();
                minTimes = 0;
                result = hmsCatalog;

                view4.isView();
                minTimes = 0;
                result = true;

                view4.getType();
                minTimes = 0;
                result = TableIf.TableType.HMS_EXTERNAL_TABLE;

                view4.getFullSchema();
                minTimes = 0;
                result = schema;

                view4.getViewText();
                minTimes = 0;
                result = "SELECT not_exists_func(k1) FROM hms_db.hms_tbl";

                view4.isSupportedHmsTable();
                minTimes = 0;
                result = true;

                view4.getDatabase();
                minTimes = 0;
                result = db;
            }
        };

        mockSnapshotAwareSchema(tbl, schema);
        mockSnapshotAwareSchema(view1, schema);
        mockSnapshotAwareSchema(view2, schema);
        mockSnapshotAwareSchema(view3, schema);
        mockSnapshotAwareSchema(view4, schema);

        db.addTableForTest(tbl);
        db.addTableForTest(view1);
        db.addTableForTest(view2);
        db.addTableForTest(view3);
        db.addTableForTest(view4);
        hmsCatalog.addDatabaseForTest(db);
    }

    private void mockSnapshotAwareSchema(HMSExternalTable table, List<Column> schema) {
        // Binding pins both the snapshot and schema per relation, so HMS mocks must implement
        // the same snapshot-aware contract as real tables instead of only the legacy overload.
        new Expectations(table) {
            {
                table.loadSnapshot((Optional<TableSnapshot>) any, (Optional<TableScanParams>) any);
                minTimes = 0;
                result = new EmptyMvccSnapshot();

                table.getFullSchema((Optional<MvccSnapshot>) any);
                minTimes = 0;
                result = schema;
            }
        };
    }

    @Test
    public void testQueryView() {
        SessionVariable sv = connectContext.getSessionVariable();
        Assertions.assertNotNull(sv);

        createDbAndTableForHmsCatalog((HMSExternalCatalog) env.getCatalogMgr().getCatalog(HMS_CATALOG));
        // force use nereids planner to query hive views
        queryViews();
    }

    private void testParseAndAnalyze(String sql) {
        try {
            checkAnalyze(sql);
        } catch (Exception exception) {
            exception.printStackTrace();
            Assert.fail();
        }
    }

    private void testParseAndAnalyzeWithThrows(String sql) {
        try {
            Assert.assertThrows(org.apache.doris.nereids.exceptions.AnalysisException.class, () -> checkAnalyze(sql));
        } catch (Exception exception) {
            exception.printStackTrace();
            Assert.fail();
        }
    }

    private void queryViews() {
        // test normal table
        testParseAndAnalyze("SELECT * FROM hms_ctl.hms_db.hms_tbl");

        // test simple view
        testParseAndAnalyze("SELECT * FROM hms_ctl.hms_db.hms_view1");

        // test view with subquery
        testParseAndAnalyze("SELECT * FROM hms_ctl.hms_db.hms_view2");

        // test view with union
        testParseAndAnalyze("SELECT * FROM hms_ctl.hms_db.hms_view3");

        // test view with not support func
        testParseAndAnalyzeWithThrows("SELECT * FROM hms_ctl.hms_db.hms_view4");

        // change to hms_ctl
        try {
            env.changeCatalog(connectContext, HMS_CATALOG);
        } catch (Exception exception) {
            exception.printStackTrace();
            Assert.fail();
        }

        // test in hms_ctl
        testParseAndAnalyze("SELECT * FROM hms_db.hms_view1");

        testParseAndAnalyze("SELECT * FROM hms_db.hms_view2");

        testParseAndAnalyze("SELECT * FROM hms_db.hms_view3");

        testParseAndAnalyzeWithThrows("SELECT * FROM hms_db.hms_view4");

        // test federated query
        testParseAndAnalyze("SELECT * FROM hms_db.hms_view3, internal.test.tbl1");

        // change to internal catalog
        try {
            env.changeCatalog(connectContext, InternalCatalog.INTERNAL_CATALOG_NAME);
        } catch (Exception exception) {
            exception.printStackTrace();
            Assert.fail();
        }

        testParseAndAnalyze("SELECT * FROM hms_ctl.hms_db.hms_view3, internal.test.tbl1");

        testParseAndAnalyze("SELECT * FROM hms_ctl.hms_db.hms_view3, test.tbl1");
    }

}
