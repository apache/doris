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

package org.apache.doris.nereids.trees.expressions;

import org.apache.doris.alter.AlterJobV2;
import org.apache.doris.alter.AlterJobV2Factory;
import org.apache.doris.alter.RollupJobV2;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.MaterializedIndexMeta;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.trees.plans.commands.CreateMTMVCommand;
import org.apache.doris.nereids.trees.plans.commands.CreateTableCommand;
import org.apache.doris.nereids.trees.plans.commands.info.CreateMTMVInfo;
import org.apache.doris.nereids.trees.plans.commands.info.CreateTableInfo;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.util.PlanChecker;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.qe.OriginStatement;
import org.apache.doris.thrift.TStorageType;
import org.apache.doris.utframe.TestWithFeService;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Maps;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.Optional;

class MatchConstantQueryTest extends TestWithFeService {
    // A view that could be created before the check.
    private static final OriginStatement EXISTING_VIEW = new OriginStatement("CREATE MATERIALIZED VIEW mv_existing AS "
            + "SELECT id AS mv_id, IF(txt MATCH_ANY q, 1, 0) AS mv_hit FROM mv_docs WHERE txt MATCH_ANY q", 0);

    @Override
    protected void runBeforeAll() throws Exception {
        createDatabase("match_constant_query");
        connectContext.setDatabase("match_constant_query");
        // The tables are empty; keep their scans in the plan.
        connectContext.getSessionVariable().setDisableNereidsRules("PRUNE_EMPTY_PARTITION");
        for (String table : new String[] {"docs", "mv_docs"}) {
            createTable("CREATE TABLE " + table + " (id INT NOT NULL, txt STRING, q STRING, "
                    + "INDEX idx_txt (txt) USING INVERTED PROPERTIES ('parser' = 'english')) "
                    + "DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 "
                    + "PROPERTIES ('replication_num' = '1')");
        }
        createView("CREATE VIEW docs_view AS SELECT id, txt, 'apple' AS q FROM docs");
    }

    @ParameterizedTest
    @ValueSource(strings = {
            // The projected MATCH becomes a virtual column of the scan.
            "SELECT id, txt MATCH q FROM docs",
            "SELECT id, txt MATCH_ALL CONCAT(q, ' pie') FROM docs WHERE id > 1",
            "SELECT id, IF(txt MATCH_PHRASE q, 1, 0) FROM docs",
            "SELECT id, NOT (txt MATCH_REGEXP q) FROM docs",
            "SELECT id, MAX(IF(txt MATCH_ANY q, 1, 0)) FROM docs GROUP BY id",
            "SELECT id, SUM(IF(txt MATCH q, 1, 0)) OVER (PARTITION BY id) FROM docs",
            "SELECT id FROM docs ORDER BY txt MATCH_PHRASE_PREFIX q, id LIMIT 3",
            "SELECT id FROM (SELECT * FROM docs ORDER BY id LIMIT 3) t WHERE txt MATCH q OR id = 1",
            "SELECT a.id FROM docs a JOIN docs b ON a.id = b.id AND (a.txt MATCH b.q OR a.id = 3)",
            "WITH c AS (SELECT * FROM docs) SELECT x.id, IF(x.txt MATCH y.q, 1, 0) FROM c x JOIN c y ON x.id = y.id",
            "SELECT id, txt MATCH CAST(RANDOM() AS STRING) FROM docs"
    })
    void testRejectsMatchQueryThatVariesByRow(String sql) {
        assertRejected(() -> plan(sql));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "SELECT id, txt MATCH 'apple' FROM docs",
            "SELECT id, IF(txt MATCH CONCAT('app', 'le'), 1, 0) FROM docs",
            "SELECT id, txt MATCH NULL FROM docs",
            "SELECT id FROM docs WHERE txt MATCH 'apple' OR id = 1",
            "SELECT id, IF(txt MATCH q, 1, 0) FROM docs_view",
            "SELECT a.id, a.txt MATCH 'apple' FROM docs a FULL OUTER JOIN docs b ON a.id = b.id",
            // FE does not fold these, but they have one value in a statement.
            "SELECT id, txt MATCH CAST(MAP_SIZE({'k': 1}) AS STRING) FROM docs",
            "SELECT id, txt MATCH CAST(CAST(CAST('10:10:10' AS TIME) AS DATETIME) AS STRING) FROM docs",
            "SELECT id, txt MATCH ARRAY_JOIN(ARRAY_MAP(x -> LOWER(x), ['APPLE']), ' ') FROM docs"
    })
    void testAllowsConstantMatchQuery(String sql) {
        Assertions.assertDoesNotThrow(() -> plan(sql));
    }

    // The definition is evaluated by every load, so a varying query must not reach it.
    @Test
    void testChecksSyncMaterializedViewDefinition() {
        String select = " AS SELECT id AS mv_id, IF(txt MATCH_ANY %s, 1, 0) AS mv_hit FROM mv_docs";
        assertRejected(() -> createMv("CREATE MATERIALIZED VIEW mv_varying"
                + String.format(select, "q")));
        assertRejected(() -> createMv("CREATE MATERIALIZED VIEW mv_filter"
                + " AS SELECT id AS mv_id, txt AS mv_txt FROM mv_docs WHERE txt MATCH_ANY q"));
        // The branch that reads a column is never taken.
        Assertions.assertDoesNotThrow(() -> createMv("CREATE MATERIALIZED VIEW mv_constant"
                + String.format(select, "IF(FALSE, q, 'apple')")));
        Assertions.assertDoesNotThrow(() -> createMv("CREATE MATERIALIZED VIEW IF NOT EXISTS mv_constant"
                + String.format(select, "q")));
    }

    // Loads into a view that was created before the check still need its filter and column expressions.
    @Test
    void testLoadsExistingSyncMaterializedViewDefinition() throws Exception {
        List<Column> schema = existingViewSchema();
        MaterializedIndexMeta meta = new MaterializedIndexMeta(1, schema, 0, 0, (short) 1, TStorageType.COLUMN,
                KeysType.DUP_KEYS, EXISTING_VIEW, null, "match_constant_query", Maps.newHashMap());
        meta.parseStmt();
        Assertions.assertNotNull(meta.getWhereClause());
        Assertions.assertNotNull(schema.get(1).getDefineExpr());
    }

    @Test
    void testLoadsPendingJobOfExistingSyncMaterializedView() throws Exception {
        long dbId = Env.getCurrentInternalCatalog().getDbOrMetaException("match_constant_query").getId();
        RollupJobV2 job = AlterJobV2Factory.createRollupJobV2("", 1, dbId, 1, "mv_docs", 1, 1, 2, "mv_docs",
                "mv_existing", existingViewSchema(), new Column("mv_where", PrimitiveType.BOOLEAN), 1, 1,
                KeysType.DUP_KEYS, (short) 1, EXISTING_VIEW, Maps.newHashMap());
        RollupJobV2 loaded = (RollupJobV2) GsonUtils.GSON.fromJson(
                GsonUtils.GSON.toJson(job, AlterJobV2.class), AlterJobV2.class);
        // Loading a job clears the context of this thread.
        connectContext.setThreadLocalInfo();
        Assertions.assertEquals(AlterJobV2.JobState.PENDING, loaded.getJobState());
        List<Column> schema = Deencapsulation.getField(loaded, "rollupSchema");
        Assertions.assertNotNull(schema.get(1).getDefineExpr());
        Column where = Deencapsulation.getField(loaded, "whereColumn");
        Assertions.assertNotNull(where.getDefineExpr());
    }

    private static List<Column> existingViewSchema() {
        return ImmutableList.of(new Column("mv_id", PrimitiveType.INT), new Column("mv_hit", PrimitiveType.TINYINT));
    }

    @Test
    void testChecksGeneratedColumnDefinition() {
        String table = "CREATE TABLE IF NOT EXISTS %s "
                + "(id INT, txt STRING, q STRING, hit BOOLEAN AS (txt MATCH_ANY %s)) "
                + "DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num' = '1')";
        assertRejected(() -> createTable(String.format(table, "generated_varying", "q")));
        Assertions.assertDoesNotThrow(
                () -> createTable(String.format(table, "generated_constant", "IF(FALSE, q, 'apple')")));
        Assertions.assertDoesNotThrow(() -> createTable(String.format(table, "generated_constant", "q")));
    }

    @Test
    void testChecksStoredQueryUnlessItsTableExists() {
        String select = " DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num' = '1') "
                + "AS SELECT id, IF(txt MATCH_ANY %s, 1, 0) AS hit FROM docs";
        String view = "CREATE MATERIALIZED VIEW IF NOT EXISTS %s BUILD DEFERRED REFRESH COMPLETE ON MANUAL" + select;
        assertRejected(() -> createMvByNereids(String.format(view, "async_mv", "q")));
        Assertions.assertDoesNotThrow(() -> createMvByNereids(String.format(view, "async_mv", "'apple'")));
        Assertions.assertDoesNotThrow(() -> createMvByNereids(String.format(view, "async_mv", "q")));

        String table = "CREATE TABLE IF NOT EXISTS %s" + select;
        assertRejected(() -> createTable(String.format(table, "ctas", "q")));
        Assertions.assertDoesNotThrow(() -> createTable(String.format(table, "docs", "q")));
    }

    @Test
    void testChecksViewUnlessItExists() {
        String query = " AS SELECT id, IF(txt MATCH_ANY %s, 1, 0) AS hit FROM docs";
        assertRejected(() -> createView("CREATE VIEW varying_view" + String.format(query, "q")));
        assertRejected(() -> createView("CREATE VIEW IF NOT EXISTS varying_view" + String.format(query, "q")));
        assertRejected(() -> createView("CREATE OR REPLACE VIEW docs_view" + String.format(query, "q")));
        Assertions.assertDoesNotThrow(
                () -> createView("CREATE VIEW IF NOT EXISTS docs_view" + String.format(query, "q")));
    }

    // Another session can drop the table after this statement was analyzed and before it creates anything.
    @Test
    void testChecksDefinitionWhenExistingTableIsDroppedMeanwhile() throws Exception {
        String properties = " DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num' = '1')";
        String query = " AS SELECT id, IF(txt MATCH_ANY q, 1, 0) AS hit FROM docs";
        String columns = " (id INT, txt STRING, q STRING, hit BOOLEAN AS (txt MATCH_ANY q)) DUPLICATE KEY(id)";
        for (String statement : ImmutableList.of(
                "CREATE TABLE IF NOT EXISTS dropped" + columns + properties,
                "CREATE TABLE IF NOT EXISTS dropped" + properties + query,
                "CREATE MATERIALIZED VIEW IF NOT EXISTS dropped BUILD DEFERRED REFRESH COMPLETE ON MANUAL"
                        + properties + query)) {
            createTable("CREATE TABLE dropped (id INT)" + properties);
            createStatementCtx(statement);
            LogicalPlan command = new NereidsParser().parseSingle(statement);
            CreateTableInfo info;
            if (command instanceof CreateMTMVCommand) {
                info = ((CreateMTMVCommand) command).getCreateMTMVInfo();
                ((CreateMTMVInfo) info).analyze(connectContext);
            } else {
                info = ((CreateTableCommand) command).getCreateTableInfo();
                Optional<LogicalPlan> ctasQuery = ((CreateTableCommand) command).getCtasQuery();
                if (ctasQuery.isPresent()) {
                    ((CreateTableCommand) command).validateCreateTableAsSelect(connectContext, ctasQuery.get());
                } else {
                    info.validate(connectContext);
                }
            }
            dropTable("dropped", true);
            assertRejected(() -> Env.getCurrentEnv().createTable(info));
        }
    }

    private void plan(String sql) {
        PlanChecker.from(connectContext).checkPlannerResult(sql);
    }

    private void assertRejected(Executable statement) {
        Exception exception = Assertions.assertThrows(Exception.class, statement);
        Assertions.assertTrue(exception.getMessage().contains("MATCH requires a constant query"),
                exception.getMessage());
    }
}
