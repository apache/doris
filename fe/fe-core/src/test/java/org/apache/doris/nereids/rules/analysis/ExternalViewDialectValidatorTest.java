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

package org.apache.doris.nereids.rules.analysis;

import org.apache.doris.catalog.TableIf.TableType;
import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.ConnectorViewMetadata;
import org.apache.doris.connector.spi.ConnectorViewMetadata.Representation;
import org.apache.doris.datasource.plugin.PluginDrivenExternalCatalog;
import org.apache.doris.datasource.plugin.PluginDrivenExternalTable;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.rules.rewrite.BindScoreToOlapScan;
import org.apache.doris.utframe.TestWithFeService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.List;
import java.util.Map;

/**
 * The query of {@code ALTER VIEW ... ADD/MODIFY DIALECT} is validated the way a read of the view analyzes its Doris SQL,
 * by the real planner, against internal tables that the view's saved namespace reaches through a catalog mapping.
 */
class ExternalViewDialectValidatorTest extends TestWithFeService {
    private static final String VIEW = "`lake`.`lake_db`.`v`";
    private static final String DORIS_SQL =
            "SELECT customer_id, CAST(SUM(amount) AS DECIMAL(20, 2)) AS amount FROM orders GROUP BY customer_id";
    private static final Representation SPARK = new Representation("sql", "spark",
            "SELECT customer_id, SUM(amount) AS amount FROM orders GROUP BY customer_id");

    @Override
    protected void runBeforeAll() throws Exception {
        createDatabase("db1");
        createDatabase("db2");
        createTable("CREATE TABLE db1.orders (customer_id BIGINT, amount DECIMAL(10, 2)) ENGINE=OLAP "
                + "DISTRIBUTED BY HASH(customer_id) BUCKETS 1 PROPERTIES (\"replication_num\" = \"1\")");
        createTable("CREATE TABLE db1.customer_tags (customer_id BIGINT, tags BITMAP BITMAP_UNION) ENGINE=OLAP "
                + "AGGREGATE KEY(customer_id) DISTRIBUTED BY HASH(customer_id) BUCKETS 1 "
                + "PROPERTIES (\"replication_num\" = \"1\")");
        createTable("CREATE TABLE db1.docs (id INT, body TEXT, "
                + "INDEX idx_body (body) USING INVERTED PROPERTIES ('parser' = 'english')) ENGINE=OLAP "
                + "DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
        connectContext.getSessionVariable().setDisableNereidsRules("PRUNE_EMPTY_PARTITION");
    }

    /**
     * An Iceberg view written by Spark in a catalog named spark_cat, which this Doris catalog maps to the internal
     * catalog, with the default namespace db1: its SQL reads internal.db1.orders by its bare name.
     */
    private static ConnectorViewMetadata view(Representation... representations) {
        return view(List.of(new ConnectorColumn("customer_id", ConnectorType.of("BIGINT"), "", true, null),
                new ConnectorColumn("amount", ConnectorType.of("DECIMALV3", 20, 2), "", true, null)), representations);
    }

    /** The same view, declaring these columns. */
    private static ConnectorViewMetadata view(List<ConnectorColumn> columns, Representation... representations) {
        return view("v", columns, representations);
    }

    /** The same view under another name. */
    private static ConnectorViewMetadata view(String name, List<ConnectorColumn> columns,
            Representation... representations) {
        return new ConnectorViewMetadata(ConnectorViewMetadata.Kind.ICEBERG_VIEW, name, List.of("lake_db"),
                columns, List.of(representations), new ConnectorViewMetadata.Version("uuid-1", 1, 0,
                        "hdfs://warehouse/lake_db/" + name + "/metadata/00001-a.metadata.json", Map.of()),
                "spark_cat", List.of("db1"), "hive", Map.of("spark_cat", "internal"), List.of("spark"), null, false);
    }

    private static PluginDrivenExternalTable viewTable(ConnectorViewMetadata view) {
        PluginDrivenExternalCatalog catalog = Mockito.mock(PluginDrivenExternalCatalog.class);
        Mockito.when(catalog.getName()).thenReturn("lake");
        Mockito.when(catalog.getId()).thenReturn(7L);
        PluginDrivenExternalTable table = Mockito.mock(PluginDrivenExternalTable.class);
        Mockito.when(table.getCatalog()).thenReturn(catalog);
        Mockito.when(table.getRemoteDbName()).thenReturn("lake_db");
        Mockito.when(table.getRemoteName()).thenReturn(view.name());
        Mockito.when(table.getName()).thenReturn(view.name());
        Mockito.when(table.getType()).thenReturn(TableType.PLUGIN_EXTERNAL_TABLE);
        Mockito.when(table.isView()).thenReturn(true);
        Mockito.when(table.usesViewMetadata()).thenReturn(true);
        Mockito.when(table.getViewMetadata()).thenReturn(view);
        return table;
    }

    private void validate(ConnectorViewMetadata view, String sql) {
        ExternalViewDialectValidator.validate(connectContext, viewTable(view), view, sql);
    }

    @Test
    void theQueryResolvesInTheViewsSavedNamespace() throws Exception {
        // WHY: the stored SQL is read with its names resolved in the view's saved namespace, so it is validated
        // there, not in the session's database, and the statement leaves the view's scope afterwards.
        // MUTATION: skip the qualifier -> orders is looked up in db2 -> red; skip the restore -> red.
        connectContext.setDatabase("db2");
        StatementContext statement = createStatementCtx("ALTER VIEW lake.lake_db.v ADD DIALECT AS " + DORIS_SQL);
        validate(view(SPARK), DORIS_SQL);
        Assertions.assertFalse(statement.inExternalViewScope());
        Assertions.assertFalse(statement.inExternalViewExpansion());
        Assertions.assertTrue(statement.getTables().containsKey(List.of("internal", "db1", "orders")));
    }

    @Test
    void theOutputMustMatchTheDeclaredColumns() {
        // WHY: the Doris SQL must return what the view declares: as many columns, named like the declared ones at
        // their positions, of types that widen to the declared ones, which a read then casts to.
        createStatementCtx("ALTER VIEW lake.lake_db.v ADD DIALECT AS SELECT 1");
        AnalysisException count = Assertions.assertThrows(AnalysisException.class,
                () -> validate(view(SPARK), "SELECT customer_id FROM orders"));
        Assertions.assertEquals("The query returns 1 columns, but view " + VIEW + " declares 2: customer_id, amount",
                count.getMessage());

        // Two columns in the wrong order are caught by their names, whatever their types.
        createStatementCtx("ALTER VIEW lake.lake_db.v ADD DIALECT AS SELECT 1");
        AnalysisException swapped = Assertions.assertThrows(AnalysisException.class,
                () -> validate(view(SPARK), "SELECT amount, customer_id FROM orders"));
        Assertions.assertEquals("Column 1 of the query is named amount, but view " + VIEW + " declares customer_id "
                + "there; alias it AS `customer_id`", swapped.getMessage());

        createStatementCtx("ALTER VIEW lake.lake_db.v ADD DIALECT AS SELECT 1");
        AnalysisException unnamed = Assertions.assertThrows(AnalysisException.class,
                () -> validate(view(SPARK), "SELECT customer_id, SUM(amount) FROM orders GROUP BY customer_id"));
        Assertions.assertTrue(unnamed.getMessage().startsWith("Column 2 of the query is named "),
                unnamed.getMessage());
        Assertions.assertTrue(unnamed.getMessage().endsWith(", but view " + VIEW + " declares amount there; alias "
                + "it AS `amount`"), unnamed.getMessage());

        createStatementCtx("ALTER VIEW lake.lake_db.v ADD DIALECT AS SELECT 1");
        AnalysisException narrowing = Assertions.assertThrows(AnalysisException.class,
                () -> validate(view(SPARK), "SELECT customer_id, SUM(amount) AS amount FROM orders "
                        + "GROUP BY customer_id"));
        Assertions.assertTrue(narrowing.getMessage().startsWith("Column amount of the query returns DECIMALV3(38, 2), "
                + "which does not widen to its type DECIMALV3(20, 2) in view " + VIEW), narrowing.getMessage());

        // Names compare ignoring case, and a type that widens to the declared one is accepted.
        createStatementCtx("ALTER VIEW lake.lake_db.v ADD DIALECT AS SELECT 1");
        validate(view(SPARK), "SELECT CAST(customer_id AS INT) AS CUSTOMER_ID, amount AS Amount FROM orders");

        // The output is read from the rewritten plan, which keeps the names the query gives it, also through a CTE
        // that the rewrite inlines.
        createStatementCtx("ALTER VIEW lake.lake_db.v ADD DIALECT AS SELECT 1");
        validate(view(SPARK), "WITH s AS (SELECT customer_id, amount FROM orders) SELECT customer_id, "
                + "CAST(SUM(amount) AS DECIMAL(20, 2)) AS amount FROM s GROUP BY customer_id");
    }

    @Test
    void queryThatReadsTheViewItselfIsACycle() {
        // WHY: the view is on the expansion path while its new SQL is validated, so SQL that reads the view, directly
        // or through other views, fails as the read of the stored SQL would. That holds also while the view stores no
        // Doris SQL yet (ADD), where choosing the view's SQL would fail first. MUTATION: skip entering the view's
        // identity -> the view's own SQL expands -> red; choose the SQL before the cycle check -> "no executable SQL
        // representation" -> red.
        ConnectorViewMetadata sparkOnly = view(SPARK);
        PluginDrivenExternalTable sparkOnlyTable = viewTable(sparkOnly);
        StatementContext statement = createStatementCtx("ALTER VIEW lake.lake_db.v ADD DIALECT AS SELECT * FROM v");
        statement.getTables().put(List.of("internal", "db1", "v"), sparkOnlyTable);
        AnalysisException add = Assertions.assertThrows(AnalysisException.class,
                () -> ExternalViewDialectValidator.validate(connectContext, sparkOnlyTable, sparkOnly,
                        "SELECT * FROM v"));
        Assertions.assertTrue(add.getMessage().contains("Circular external view reference: " + VIEW),
                add.getMessage());

        ConnectorViewMetadata withDoris = view(SPARK, new Representation("sql", "doris", DORIS_SQL));
        PluginDrivenExternalTable withDorisTable = viewTable(withDoris);
        StatementContext modify = createStatementCtx("ALTER VIEW lake.lake_db.v MODIFY DIALECT AS SELECT * FROM v");
        modify.getTables().put(List.of("internal", "db1", "v"), withDorisTable);
        AnalysisException cycle = Assertions.assertThrows(AnalysisException.class,
                () -> ExternalViewDialectValidator.validate(connectContext, withDorisTable, withDoris,
                        "SELECT * FROM v"));
        Assertions.assertTrue(cycle.getMessage().contains("Circular external view reference: " + VIEW),
                cycle.getMessage());
        Assertions.assertFalse(modify.inExternalViewExpansion(), "the view leaves the expansion path on failure");
    }

    @Test
    void queryWithALeadingHintThatReadsATableNamedLikeTheViewIsValidated() {
        // WHY: the query is planned as the body of a subquery that stands for the view, and the planner turns a
        // subquery whose query carries a LEADING hint into a common table expression named by the subquery's alias.
        // Named after the view, that alias made the query's one-part reference to a table of the same name look
        // like a recursive reference, so the table was not collected before the statement took its read locks and
        // the valid query was refused. MUTATION: alias the subquery by the view's name only -> "Cannot read table
        // ... it was not collected before the statement took its read locks" -> red.
        ConnectorViewMetadata ordersView = view("orders", List.of(
                new ConnectorColumn("customer_id", ConnectorType.of("BIGINT"), "", true, null),
                new ConnectorColumn("amount", ConnectorType.of("DECIMALV3", 20, 2), "", true, null)), SPARK);
        String sql = "SELECT /*+ LEADING(orders t) */ orders.customer_id, "
                + "CAST(SUM(orders.amount) AS DECIMAL(20, 2)) AS amount FROM orders "
                + "JOIN customer_tags t ON orders.customer_id = t.customer_id GROUP BY orders.customer_id";
        StatementContext statement = createStatementCtx("ALTER VIEW lake.lake_db.orders ADD DIALECT AS " + sql);
        ExternalViewDialectValidator.validate(connectContext, viewTable(ordersView), ordersView, sql);
        Assertions.assertTrue(statement.getTables().containsKey(List.of("internal", "db1", "orders")));
        Assertions.assertTrue(statement.getTables().containsKey(List.of("internal", "db1", "customer_tags")));
    }

    @Test
    void theQueryIsAQueryUnderTheDefaultSqlMode() {
        // A body that writes a file is no query; the stored SQL would fail every read.
        createStatementCtx("ALTER VIEW lake.lake_db.v ADD DIALECT AS SELECT 1");
        AnalysisException outfile = Assertions.assertThrows(AnalysisException.class,
                () -> validate(view(SPARK), "SELECT customer_id, amount FROM orders INTO OUTFILE 'file:///tmp/x_' "
                        + "FORMAT AS CSV"));
        Assertions.assertEquals("View " + VIEW + " must contain a query", outfile.getMessage());
    }

    @Test
    void theCallerNeedsSelectOnWhatTheQueryReads() throws Exception {
        // WHY: a read of the view checks the reader's privileges on what its SQL reads (invoker rights), so the
        // statement that stores the SQL checks its caller's. MUTATION: skip CheckPrivileges -> red.
        addUser("view_dialect_editor", true);
        try {
            useUser("view_dialect_editor");
            createStatementCtx("ALTER VIEW lake.lake_db.v ADD DIALECT AS " + DORIS_SQL);
            AnalysisException denied = Assertions.assertThrows(AnalysisException.class,
                    () -> validate(view(SPARK), DORIS_SQL));
            Assertions.assertTrue(denied.getMessage().contains("denied"), denied.getMessage());
            Assertions.assertTrue(denied.getMessage().contains("orders"), denied.getMessage());

            useUser("root");
            grantPriv("GRANT SELECT_PRIV ON internal.db1.orders TO view_dialect_editor");
            useUser("view_dialect_editor");
            createStatementCtx("ALTER VIEW lake.lake_db.v ADD DIALECT AS " + DORIS_SQL);
            validate(view(SPARK), DORIS_SQL);
        } finally {
            useUser("root");
        }
    }

    @Test
    void theCallerNeedsSelectOnTheColumnAnInSubqueryCompares() throws Exception {
        // WHY: a read checks privileges after it unnests subqueries, where the left operand of IN has become a join
        // condition; the analyzed plan keeps that operand only in its apply node, whose compared expression the
        // column check does not visit. MUTATION: check privileges on the analyzed plan -> amount is not checked -> red.
        addUser("view_dialect_column_editor", true);
        try {
            grantPriv("GRANT SELECT_PRIV(customer_id) ON internal.db1.orders TO view_dialect_column_editor");
            useUser("view_dialect_column_editor");
            String probe = "SELECT customer_id, CAST(0 AS DECIMAL(20, 2)) AS amount FROM orders "
                    + "WHERE amount IN (SELECT CAST(4.50 AS DECIMAL(10, 2)))";
            createStatementCtx("ALTER VIEW lake.lake_db.v ADD DIALECT AS " + probe);
            AnalysisException denied = Assertions.assertThrows(AnalysisException.class,
                    () -> validate(view(SPARK), probe));
            Assertions.assertTrue(denied.getMessage().contains("[internal].[db1].[orders].[amount]"),
                    denied.getMessage());

            // The same shape over the column the caller may read passes.
            String granted = "SELECT customer_id, CAST(0 AS DECIMAL(20, 2)) AS amount FROM orders "
                    + "WHERE customer_id IN (SELECT 1)";
            createStatementCtx("ALTER VIEW lake.lake_db.v ADD DIALECT AS " + granted);
            validate(view(SPARK), granted);
        } finally {
            useUser("root");
        }
    }

    @Test
    void scoreIsCheckedAsInTheBodyOfAView() {
        // WHY: a read runs the stored SQL as the body of a view, where score() needs ORDER BY score() with LIMIT,
        // which only the outermost query may omit; checked as a query of its own, such SQL would be stored and then
        // fail every read. MUTATION: plan the query without the subquery around it -> the first query passes -> red.
        ConnectorViewMetadata scored = view(List.of(new ConnectorColumn("id", ConnectorType.of("INT"), "", true, null),
                new ConnectorColumn("s", ConnectorType.of("FLOAT"), "", true, null)), SPARK);
        String unordered = "SELECT id, score() AS s FROM docs WHERE body MATCH 'apple' AND score() > 0.00001";
        createStatementCtx("ALTER VIEW lake.lake_db.v ADD DIALECT AS " + unordered);
        AnalysisException refused = Assertions.assertThrows(AnalysisException.class,
                () -> validate(scored, unordered));
        Assertions.assertTrue(refused.getMessage().contains(BindScoreToOlapScan.NESTED_SELECT_ERROR),
                refused.getMessage());

        String top = "SELECT id, score() AS s FROM docs WHERE body MATCH 'apple' ORDER BY s DESC LIMIT 2";
        createStatementCtx("ALTER VIEW lake.lake_db.v ADD DIALECT AS " + top);
        validate(scored, top);
    }

    @Test
    void queryThatAReadRefusesInItsRewriteIsRefused() {
        // WHY: some queries pass the analysis and fail only when a read rewrites them, such as an IN subquery over a
        // bitmap that refers to the outer query; stored, such SQL would fail every read. MUTATION: validate only the
        // analyzed plan -> the query passes -> red.
        String correlated = "SELECT customer_id, CAST(0 AS DECIMAL(20, 2)) AS amount FROM orders o "
                + "WHERE customer_id IN (SELECT tags FROM customer_tags t WHERE t.customer_id = o.customer_id)";
        createStatementCtx("ALTER VIEW lake.lake_db.v ADD DIALECT AS " + correlated);
        AnalysisException refused = Assertions.assertThrows(AnalysisException.class,
                () -> validate(view(SPARK), correlated));
        Assertions.assertTrue(refused.getMessage().contains("In bitmap does not support correlated subquery"),
                refused.getMessage());
    }
}
