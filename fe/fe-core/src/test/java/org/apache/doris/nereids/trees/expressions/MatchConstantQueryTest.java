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

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.MaterializedIndexMeta;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.nereids.util.PlanChecker;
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

class MatchConstantQueryTest extends TestWithFeService {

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
            "SELECT a.id, a.txt MATCH 'apple' FROM docs a FULL OUTER JOIN docs b ON a.id = b.id"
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
        Assertions.assertDoesNotThrow(() -> createMv("CREATE MATERIALIZED VIEW mv_constant"
                + String.format(select, "'apple'")));
    }

    // Loads into a view that was created before the check still need its filter and column expressions.
    @Test
    void testLoadsExistingSyncMaterializedViewDefinition() throws Exception {
        List<Column> schema = ImmutableList.of(
                new Column("mv_id", PrimitiveType.INT), new Column("mv_hit", PrimitiveType.TINYINT));
        MaterializedIndexMeta meta = new MaterializedIndexMeta(1, schema, 0, 0, (short) 1, TStorageType.COLUMN,
                KeysType.DUP_KEYS, new OriginStatement("CREATE MATERIALIZED VIEW mv_existing AS "
                        + "SELECT id AS mv_id, IF(txt MATCH_ANY q, 1, 0) AS mv_hit FROM mv_docs "
                        + "WHERE txt MATCH_ANY q", 0),
                null, "match_constant_query", Maps.newHashMap());
        meta.parseStmt();
        Assertions.assertNotNull(meta.getWhereClause());
        Assertions.assertNotNull(schema.get(1).getDefineExpr());
    }

    @Test
    void testChecksGeneratedColumnDefinition() {
        String table = "CREATE TABLE %s (id INT, txt STRING, q STRING, hit BOOLEAN AS (txt MATCH_ANY %s)) "
                + "DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num' = '1')";
        assertRejected(() -> createTable(String.format(table, "generated_varying", "q")));
        Assertions.assertDoesNotThrow(
                () -> createTable(String.format(table, "generated_constant", "CONCAT('app', 'le')")));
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
