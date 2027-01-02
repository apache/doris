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

import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.mtmv.MTMVRefreshEnum.MTMVState;
import org.apache.doris.utframe.TestWithFeService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class MTMVSchemaChangeTest extends TestWithFeService {
    // t1 => v1 => mv1
    @Test
    public void testDropBaseView() throws Exception {
        createDatabaseAndUse("db1");
        createTables(
                "CREATE TABLE IF NOT EXISTS t1 (\n"
                        + "    id varchar(10),\n"
                        + "    score String\n"
                        + ")\n"
                        + "DUPLICATE KEY(id)\n"
                        + "DISTRIBUTED BY HASH(id) BUCKETS 1\n"
                        + "PROPERTIES (\n"
                        + "  \"replication_num\" = \"1\"\n"
                        + ")\n"
        );
        createView("create view v1 as select * from t1");
        createMvByNereids("create materialized view mv1 BUILD DEFERRED REFRESH COMPLETE ON MANUAL\n"
                + "        DISTRIBUTED BY RANDOM BUCKETS 1\n"
                + "        PROPERTIES ('replication_num' = '1') \n"
                + "        as select * from v1 ;");
        Database db1 = Env.getCurrentEnv().getInternalCatalog().getDbOrAnalysisException("db1");
        MTMV mtmv = (MTMV) db1.getTableOrAnalysisException("mv1");
        MTMVRefreshSnapshot mtmvRefreshSnapshot = new MTMVRefreshSnapshot();
        mtmv.setRefreshSnapshot(mtmvRefreshSnapshot);
        Assertions.assertTrue(mtmv.getRefreshSnapshot().equals(mtmvRefreshSnapshot));
        Assertions.assertTrue(mtmv.getSchemaChangeVersion() == 0);
        Assertions.assertTrue(mtmv.getStatus().getState().equals(MTMVState.INIT));
        dropView("drop view v1");
        Assertions.assertFalse(mtmv.getRefreshSnapshot().equals(mtmvRefreshSnapshot));
        Assertions.assertTrue(mtmv.getSchemaChangeVersion() == 1);
        Assertions.assertTrue(mtmv.getStatus().getState().equals(MTMVState.SCHEMA_CHANGE));
    }

    @Test
    public void testDropBaseTable() throws Exception {
        createDatabaseAndUse("db2");
        createTables(
                "CREATE TABLE IF NOT EXISTS t1 (\n"
                        + "    id varchar(10),\n"
                        + "    score String\n"
                        + ")\n"
                        + "DUPLICATE KEY(id)\n"
                        + "DISTRIBUTED BY HASH(id) BUCKETS 1\n"
                        + "PROPERTIES (\n"
                        + "  \"replication_num\" = \"1\"\n"
                        + ")\n"
        );
        createView("create view v1 as select * from t1");
        createMvByNereids("create materialized view mv1 BUILD DEFERRED REFRESH COMPLETE ON MANUAL\n"
                + "        DISTRIBUTED BY RANDOM BUCKETS 1\n"
                + "        PROPERTIES ('replication_num' = '1') \n"
                + "        as select * from v1 ;");
        Database db2 = Env.getCurrentEnv().getInternalCatalog().getDbOrAnalysisException("db2");
        MTMV mtmv = (MTMV) db2.getTableOrAnalysisException("mv1");
        MTMVRefreshSnapshot mtmvRefreshSnapshot = new MTMVRefreshSnapshot();
        mtmv.setRefreshSnapshot(mtmvRefreshSnapshot);
        Assertions.assertTrue(mtmv.getRefreshSnapshot().equals(mtmvRefreshSnapshot));
        Assertions.assertTrue(mtmv.getSchemaChangeVersion() == 0);
        Assertions.assertTrue(mtmv.getStatus().getState().equals(MTMVState.INIT));
        dropTable("t1", true);
        Assertions.assertFalse(mtmv.getRefreshSnapshot().equals(mtmvRefreshSnapshot));
        Assertions.assertTrue(mtmv.getSchemaChangeVersion() == 1);
        Assertions.assertTrue(mtmv.getStatus().getState().equals(MTMVState.SCHEMA_CHANGE));
    }

    @Test
    public void testDropBaseDatabase() throws Exception {
        createDatabase("db_drop_src_force");
        createDatabase("db_drop_src_normal");
        createDatabase("db_drop_mv");

        useDatabase("db_drop_src_force");
        createTables(
                "CREATE TABLE IF NOT EXISTS t1 (\n"
                        + "    id varchar(10),\n"
                        + "    score String\n"
                        + ")\n"
                        + "DUPLICATE KEY(id)\n"
                        + "DISTRIBUTED BY HASH(id) BUCKETS 1\n"
                        + "PROPERTIES (\"replication_num\" = \"1\")\n",
                "CREATE TABLE IF NOT EXISTS t2 (\n"
                        + "    id varchar(10),\n"
                        + "    score String\n"
                        + ")\n"
                        + "DUPLICATE KEY(id)\n"
                        + "DISTRIBUTED BY HASH(id) BUCKETS 1\n"
                        + "PROPERTIES (\"replication_num\" = \"1\")\n"
        );
        createView("create view v_src as select * from db_drop_src_force.t1");
        createMvByNereids("create materialized view mv_in_src BUILD DEFERRED REFRESH COMPLETE ON MANUAL\n"
                + "        DISTRIBUTED BY RANDOM BUCKETS 1\n"
                + "        PROPERTIES ('replication_num' = '1')\n"
                + "        as select * from db_drop_src_force.t1;");

        useDatabase("db_drop_src_normal");
        createTables(
                "CREATE TABLE IF NOT EXISTS t3 (\n"
                        + "    id varchar(10),\n"
                        + "    score String\n"
                        + ")\n"
                        + "DUPLICATE KEY(id)\n"
                        + "DISTRIBUTED BY HASH(id) BUCKETS 1\n"
                        + "PROPERTIES (\"replication_num\" = \"1\")\n"
        );

        useDatabase("db_drop_mv");
        // Multi-table join MV reading two tables in db_drop_src_force (must be invalidated once).
        createMvByNereids("create materialized view mv_join BUILD DEFERRED REFRESH COMPLETE ON MANUAL\n"
                + "        DISTRIBUTED BY RANDOM BUCKETS 1\n"
                + "        PROPERTIES ('replication_num' = '1')\n"
                + "        as select a.id, b.score from db_drop_src_force.t1 a join db_drop_src_force.t2 b"
                + "        on a.id = b.id;");
        // View-mediated MV reading db_drop_src_force.v_src -> db_drop_src_force.t1.
        createMvByNereids("create materialized view mv_via_view BUILD DEFERRED REFRESH COMPLETE ON MANUAL\n"
                + "        DISTRIBUTED BY RANDOM BUCKETS 1\n"
                + "        PROPERTIES ('replication_num' = '1')\n"
                + "        as select * from db_drop_src_force.v_src;");
        // View-mediated MV reading a view in the surviving db_drop_mv -> db_drop_src_force.t1
        // (dropView does not fire, so only dropTablesAsync invalidates this MV).
        createView("create view v_in_mv_db as select * from db_drop_src_force.t1");
        createMvByNereids("create materialized view mv_via_surviving_view BUILD DEFERRED REFRESH COMPLETE ON MANUAL\n"
                + "        DISTRIBUTED BY RANDOM BUCKETS 1\n"
                + "        PROPERTIES ('replication_num' = '1')\n"
                + "        as select * from db_drop_mv.v_in_mv_db;");
        // Chained MV reading db_drop_src_force.mv_in_src.
        createMvByNereids("create materialized view mv_chained BUILD DEFERRED REFRESH COMPLETE ON MANUAL\n"
                + "        DISTRIBUTED BY RANDOM BUCKETS 1\n"
                + "        PROPERTIES ('replication_num' = '1')\n"
                + "        as select * from db_drop_src_force.mv_in_src;");
        // MV reading db_drop_src_normal.t3 (unaffected by dropping db_drop_src_force).
        createMvByNereids("create materialized view mv_normal BUILD DEFERRED REFRESH COMPLETE ON MANUAL\n"
                + "        DISTRIBUTED BY RANDOM BUCKETS 1\n"
                + "        PROPERTIES ('replication_num' = '1')\n"
                + "        as select * from db_drop_src_normal.t3;");

        Database mvDb = Env.getCurrentEnv().getInternalCatalog().getDbOrAnalysisException("db_drop_mv");
        MTMV mvJoin = (MTMV) mvDb.getTableOrAnalysisException("mv_join");
        MTMV mvViaView = (MTMV) mvDb.getTableOrAnalysisException("mv_via_view");
        MTMV mvViaSurvivingView = (MTMV) mvDb.getTableOrAnalysisException("mv_via_surviving_view");
        MTMV mvChained = (MTMV) mvDb.getTableOrAnalysisException("mv_chained");
        MTMV mvNormal = (MTMV) mvDb.getTableOrAnalysisException("mv_normal");

        MTMVRefreshSnapshot snapJoin = new MTMVRefreshSnapshot();
        MTMVRefreshSnapshot snapViaView = new MTMVRefreshSnapshot();
        MTMVRefreshSnapshot snapViaSurvivingView = new MTMVRefreshSnapshot();
        MTMVRefreshSnapshot snapChained = new MTMVRefreshSnapshot();
        MTMVRefreshSnapshot snapNormal = new MTMVRefreshSnapshot();
        mvJoin.setRefreshSnapshot(snapJoin);
        mvViaView.setRefreshSnapshot(snapViaView);
        mvViaSurvivingView.setRefreshSnapshot(snapViaSurvivingView);
        mvChained.setRefreshSnapshot(snapChained);
        mvNormal.setRefreshSnapshot(snapNormal);

        // 1. Force drop db_drop_src_force.
        Env.getCurrentEnv().getInternalCatalog().dropDb("db_drop_src_force", false, true);

        Assertions.assertEquals(MTMVState.SCHEMA_CHANGE, mvJoin.getStatus().getState());
        Assertions.assertNotEquals(snapJoin, mvJoin.getRefreshSnapshot());
        Assertions.assertEquals(1, mvJoin.getSchemaChangeVersion());
        Assertions.assertTrue(mvJoin.getStatus().getSchemaChangeDetail()
                .contains("The base table has been deleted:"));

        Assertions.assertEquals(MTMVState.SCHEMA_CHANGE, mvViaView.getStatus().getState());
        Assertions.assertNotEquals(snapViaView, mvViaView.getRefreshSnapshot());
        Assertions.assertTrue(mvViaView.getStatus().getSchemaChangeDetail()
                .contains("The base table has been deleted:"));

        Assertions.assertEquals(MTMVState.SCHEMA_CHANGE, mvViaSurvivingView.getStatus().getState());
        Assertions.assertNotEquals(snapViaSurvivingView, mvViaSurvivingView.getRefreshSnapshot());
        Assertions.assertEquals(1, mvViaSurvivingView.getSchemaChangeVersion());
        Assertions.assertTrue(mvViaSurvivingView.getStatus().getSchemaChangeDetail()
                .contains("The base table has been deleted:"));

        Assertions.assertEquals(MTMVState.SCHEMA_CHANGE, mvChained.getStatus().getState());
        Assertions.assertNotEquals(snapChained, mvChained.getRefreshSnapshot());
        Assertions.assertEquals(1, mvChained.getSchemaChangeVersion());

        // Unaffected MV stays INIT with intact snapshot.
        Assertions.assertEquals(MTMVState.INIT, mvNormal.getStatus().getState());
        Assertions.assertEquals(snapNormal, mvNormal.getRefreshSnapshot());
        Assertions.assertEquals(0, mvNormal.getSchemaChangeVersion());

        // 2. Non-force drop db_drop_src_normal.
        Env.getCurrentEnv().getInternalCatalog().dropDb("db_drop_src_normal", false, false);

        Assertions.assertEquals(MTMVState.SCHEMA_CHANGE, mvNormal.getStatus().getState());
        Assertions.assertNotEquals(snapNormal, mvNormal.getRefreshSnapshot());
        Assertions.assertEquals(1, mvNormal.getSchemaChangeVersion());
        Assertions.assertTrue(mvNormal.getStatus().getSchemaChangeDetail()
                .contains("The base table has been deleted:"));
    }
}
