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

package org.apache.doris.nereids.rules.exploration.mv;

import org.apache.doris.alter.AlterJobV2.JobState;
import org.apache.doris.alter.AlterJobV2Factory;
import org.apache.doris.alter.RollupJobV2;
import org.apache.doris.analysis.Expr;
import org.apache.doris.analysis.FunctionCallExpr;
import org.apache.doris.analysis.SlotRef;
import org.apache.doris.analysis.StringLiteral;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.MaterializedIndexMeta;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.nereids.NereidsPlanner;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.properties.PhysicalProperties;
import org.apache.doris.nereids.trees.expressions.FlightSqlPlaceholder;
import org.apache.doris.nereids.trees.plans.PlaceholderId;
import org.apache.doris.nereids.trees.plans.commands.CreateMTMVCommand;
import org.apache.doris.nereids.trees.plans.commands.CreateMaterializedViewCommand;
import org.apache.doris.nereids.trees.plans.commands.ExplainCommand.ExplainLevel;
import org.apache.doris.nereids.trees.plans.commands.insert.InsertIntoTableCommand;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.qe.OriginStatement;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.VariableMgr;
import org.apache.doris.utframe.TestWithFeService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

class MaterializedViewAnalyzerOptionsTest extends TestWithFeService {
    private static final String MATCH = "MATCH(body, 'app', '{\"search_analyzer\":\"standard\"}')";
    private static final String SEARCH = "SEARCH('body:app', '{\"index_analyzers\":{\"body\":\"standard\"}}')";
    private static final String LEGACY_MATCH = "body MATCH 'app' USING ANALYZER standard";
    private static final String LEGACY_SEARCH = "SEARCH('app', '{\"default_field\":\"body\",\"mode\":\"standard\"}')";
    private static final String ERROR = "MATCH and SEARCH analyzer options are not supported "
            + "in materialized view definitions";

    @Override
    protected void runBeforeAll() throws Exception {
        createDatabase("mv_analyzer");
        useDatabase("mv_analyzer");
        createTable("CREATE TABLE docs (id INT, body STRING, "
                + "INDEX idx_body (body) USING INVERTED PROPERTIES('parser' = 'standard')) "
                + "DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
        createTable("CREATE TABLE hits (id INT) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 "
                + "PROPERTIES ('replication_num' = '1')");
        connectContext.getSessionVariable().setEnableMaterializedViewRewrite(true);
        connectContext.getSessionVariable().setEnableDmlMaterializedViewRewrite(true);
    }

    @Test
    void syncViewChecksNestedPredicates() throws Exception {
        validateSync(LEGACY_MATCH);
        AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                () -> validateSync("id = 1 OR " + MATCH));
        Assertions.assertTrue(error.getMessage().contains(ERROR), error.getMessage());
    }

    private void validateSync(String predicate) throws Exception {
        validateSync("docs", predicate);
    }

    private void validateSync(String source, String predicate) throws Exception {
        String sql = "CREATE MATERIALIZED VIEW sync_mv AS SELECT id AS doc_id FROM " + source + " WHERE " + predicate;
        createStatementCtx(sql);
        SessionVariable session = connectContext.getSessionVariable();
        try {
            connectContext.setSessionVariable(VariableMgr.cloneSessionVariable(session));
            ((CreateMaterializedViewCommand) new NereidsParser().parseSingle(sql)).validate(connectContext);
        } finally {
            connectContext.setSessionVariable(session);
        }
    }

    @Test
    void searchOptionsInProjectedAliasSurviveEmptyInput() throws Exception {
        String predicate = "SEARCH('body:app', opts)";
        String source = "(SELECT id, body, '%s' AS opts FROM docs) t";
        String legacy = String.format(source, "{}");
        String optIn = String.format(source, "{\"search_analyzer\":\"standard\"}");
        validateSync(legacy, predicate);
        AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                () -> validateSync(optIn, predicate));
        Assertions.assertTrue(error.getMessage().contains(ERROR), error.getMessage());
        assertRewriteHook(true, "SELECT id FROM " + legacy + " WHERE " + predicate);
        assertRewriteHook(false, "SELECT id FROM " + optIn + " WHERE " + predicate);
    }

    @Test
    void syncSearchCannotPersistUnresolvedOptions() throws Exception {
        validateSync(LEGACY_SEARCH);
        AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                () -> validateSync("SEARCH('body:app', body)"));
        Assertions.assertTrue(error.getMessage().contains("constant JSON string"), error.getMessage());
    }

    @Test
    void syncSearchFoldsTheWholeOptionsArgument() throws Exception {
        validateSync("SEARCH('body:app', IF(TRUE, '{}', body))");
        validateSync("SEARCH('body:app', CASE WHEN TRUE THEN '{}' ELSE body END)");
        validateSync("SEARCH('body:app', IF(id = 1, '{}', '{}'))");
    }

    @Test
    void syncSearchRejectsRowDependentOptions() {
        String legacy = "'{\"mode\":\"standard\"}'";
        for (String options : new String[] {"IF(id = 1, '{}', " + legacy + ")",
                "CASE WHEN id = 1 THEN '{}' ELSE " + legacy + " END"}) {
            AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                    () -> validateSync("SEARCH('body:app', " + options + ")"), options);
            Assertions.assertTrue(error.getMessage().contains("constant JSON string"), error.getMessage());
        }
    }

    @Test
    void syncSearchChecksEvenUnselectedAnalyzerOptions() {
        String optIn = "'{\"search_analyzer\":\"standard\"}'";
        assertSyncAnalyzerRejected("SEARCH('body:app', IF(TRUE, '{}', " + optIn + "))");
        assertSyncAnalyzerRejected("SEARCH('body:app', CASE WHEN TRUE THEN '{}' ELSE " + optIn + " END)");
    }

    @Test
    void syncSearchRejectsSqlNullOptions() {
        assertInvalidOptions("CAST(NULL AS STRING)", "constant JSON string");
        assertInvalidOptions("IF(TRUE, CAST(NULL AS STRING), body)", "constant JSON string");
    }

    @Test
    void syncSearchRequiresAnOptionsObject() {
        assertInvalidOptions("'null'", "SEARCH options must be a JSON object");
        assertInvalidOptions("IF(TRUE, 'null', body)", "SEARCH options must be a JSON object");
        assertInvalidOptions("'{invalid'", "Invalid search options JSON");
    }

    private void assertInvalidOptions(String options, String message) {
        AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                () -> validateSync("SEARCH('body:app', " + options + ")"), options);
        Assertions.assertTrue(error.getMessage().contains(message), error.getMessage());
    }

    @Test
    void syncSearchSimplifiesTheSelectedValue() throws Exception {
        validateSync("SEARCH('body:app', IF(id <=> id, '{}', body))");
        validateSync("SEARCH('body:app', CASE WHEN id <=> id THEN '{}' ELSE body END)");
        validateSync("SEARCH('body:app', IF(TRUE, '{}', 'not json'))");
        validateSync("SEARCH('body:app', '')");
    }

    @Test
    void syncSearchChecksWrappedChoicesButNotConditions() throws Exception {
        String optIn = "'{\"search_analyzer\":\"standard\"}'";
        validateSync("SEARCH('body:app', IF(TRUE, '{}', COALESCE('{}', body)))");
        validateSync("SEARCH('body:app', IF(" + optIn + " IS NOT NULL, '{}', body))");
        assertSyncAnalyzerRejected("SEARCH('body:app', IF(TRUE, '{}', COALESCE(" + optIn + ", body)))");
        assertSyncAnalyzerRejected("SEARCH('body:app', IF(TRUE, '{}', COALESCE(body, " + optIn + ")))");
        assertSyncAnalyzerRejected("SEARCH('body:app', IF(TRUE, '{}', CONCAT(IF(id = 1, " + optIn + ", '{}'), '')))");
    }

    @Test
    void syncSearchFollowsProjectedOptionsThroughAliases() throws Exception {
        createFunction("CREATE ALIAS FUNCTION mv_search_projected(STRING) WITH PARAMETER(opts) "
                + "AS SEARCH('body:app', opts)");
        String source = "(SELECT id, c AS d FROM (SELECT id, b AS c FROM "
                + "(SELECT id, a AS b FROM (SELECT id, %s AS a FROM docs) t1) t2) t3) t4";
        String legacy = String.format(source, "'{}'");
        String optIn = String.format(source, "'{\"index_analyzers\":{\"body\":\"standard\"}}'");
        for (String call : new String[] {"SEARCH('body:app', ", "mv_search_projected("}) {
            validateSync(legacy, call + "d)");
            assertSyncAnalyzerRejected(optIn, call + "IF(TRUE, '{}', d))");
        }
    }

    @Test
    void syncSearchChecksExpandedAliasBody() throws Exception {
        createFunction("CREATE ALIAS FUNCTION mv_search_body(STRING) WITH PARAMETER(q) "
                + "AS SEARCH(q, '{\"search_analyzer\":\"standard\"}')");
        assertSyncAnalyzerRejected("mv_search_body('body:app')");
    }

    @Test
    void syncSearchChecksAliasArgumentsAfterSubstitution() throws Exception {
        createFunction("CREATE ALIAS FUNCTION mv_search_opts(STRING) WITH PARAMETER(opts) "
                + "AS SEARCH('body:app', opts)");
        validateSync("mv_search_opts('{}')");
        validateSync("mv_search_opts(IF(TRUE, '{}', body))");
        validateSync("(SELECT id, '{}' AS opts FROM docs) t", "mv_search_opts(opts)");
        String optIn = "'{\"index_analyzers\":{\"body\":\"standard\"}}'";
        assertSyncAnalyzerRejected("mv_search_opts(" + optIn + ")");
        assertSyncAnalyzerRejected("mv_search_opts(IF(TRUE, '{}', " + optIn + "))");
        assertSyncAnalyzerRejected("(SELECT id, " + optIn + " AS opts FROM docs) t", "mv_search_opts(opts)");
    }

    private void assertSyncAnalyzerRejected(String predicate) {
        assertSyncAnalyzerRejected("docs", predicate);
    }

    private void assertSyncAnalyzerRejected(String source, String predicate) {
        AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                () -> validateSync(source, predicate), predicate);
        Assertions.assertTrue(error.getMessage().contains(ERROR), error.getMessage());
    }

    @Test
    void loadRejectsRollupFilterThatRebindsToMatchOptions() throws Exception {
        createTable("CREATE TABLE rollup_docs (id INT, body STRING, "
                + "INDEX idx_body (body) USING INVERTED PROPERTIES('parser' = 'standard')) "
                + "DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
        String signature = "match_any(STRING, STRING, STRING)";
        createFunction("CREATE ALIAS FUNCTION " + signature + " WITH PARAMETER(x, y, z) AS "
                + "starts_with(concat(x, y, z), 'app')");
        String insert = "INSERT INTO rollup_docs VALUES (1, 'app')";
        try {
            createMv("CREATE MATERIALIZED VIEW rollup_alias AS SELECT id AS doc_id FROM rollup_docs "
                    + "WHERE match_any(body, 'app', '{\"search_analyzer\":\"standard\"}')");
            planInsert(insert);
        } finally {
            executeSql("DROP FUNCTION IF EXISTS " + signature);
        }
        // Creation stores the expanded alias. Replay parses the saved SQL again and now binds MATCH options.
        OlapTable table = (OlapTable) Env.getCurrentInternalCatalog().getDbOrMetaException("mv_analyzer")
                .getTableOrMetaException("rollup_docs");
        table.getIndexMetaByIndexId(table.getIndexIdByName("rollup_alias")).parseStmt();
        AnalysisException error = Assertions.assertThrows(AnalysisException.class, () -> planInsert(insert));
        Assertions.assertTrue(error.getMessage().contains(ERROR), error.getMessage());
    }

    @Test
    void loadChecksRecoveredRollupFilterBeforeTheWriterDatabaseRebindsIt() throws Exception {
        createTable("CREATE TABLE rollup_writer_docs (id INT, body STRING, "
                + "INDEX idx_body (body) USING INVERTED PROPERTIES('parser' = 'standard')) "
                + "DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
        String signature = "match_any(STRING, STRING, STRING)";
        String alias = " WITH PARAMETER(x, y, z) AS starts_with(concat(x, y, z), 'app')";
        createFunction("CREATE ALIAS FUNCTION " + signature + alias);
        try {
            createMv("CREATE MATERIALIZED VIEW rollup_writer_alias AS SELECT id AS doc_id FROM rollup_writer_docs "
                    + "WHERE match_any(body, 'app', '{\"search_analyzer\":\"standard\"}')");
        } finally {
            executeSql("DROP FUNCTION IF EXISTS " + signature);
        }
        OlapTable table = (OlapTable) Env.getCurrentInternalCatalog().getDbOrMetaException("mv_analyzer")
                .getTableOrMetaException("rollup_writer_docs");
        table.getIndexMetaByIndexId(table.getIndexIdByName("rollup_writer_alias")).parseStmt();

        // The writer's own alias must not replace the recovered MATCH options and hide them from the check.
        createDatabase("mv_analyzer_writer");
        useDatabase("mv_analyzer_writer");
        String writerSignature = "mv_analyzer_writer." + signature;
        createFunction("CREATE ALIAS FUNCTION " + writerSignature + alias);
        try {
            AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                    () -> planInsert("INSERT INTO mv_analyzer.rollup_writer_docs VALUES (1, 'app')"));
            Assertions.assertTrue(error.getMessage().contains(ERROR), error.getMessage());
        } finally {
            executeSql("DROP FUNCTION IF EXISTS " + writerSignature);
            useDatabase("mv_analyzer");
        }
    }

    @Test
    void rollupColumnKeepsItsAliasAndNeverRebindsToMatchOptions() throws Exception {
        createTable("CREATE TABLE rollup_column_docs (id INT, body STRING, "
                + "INDEX idx_body (body) USING INVERTED PROPERTIES('parser' = 'standard')) "
                + "DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
        String signature = "match_any(STRING, STRING, STRING)";
        createFunction("CREATE ALIAS FUNCTION " + signature + " WITH PARAMETER(x, y, z) AS "
                + "starts_with(concat(x, y, z), 'app')");
        String insert = "INSERT INTO rollup_column_docs VALUES (1, 'app')";
        try {
            createMv("CREATE MATERIALIZED VIEW rollup_column AS SELECT id AS doc_id, "
                    + "IF(match_any(body, 'app', '{\"search_analyzer\":\"standard\"}'), 1, 0) AS hit "
                    + "FROM rollup_column_docs");
        } finally {
            executeSql("DROP FUNCTION IF EXISTS " + signature);
        }
        OlapTable table = (OlapTable) Env.getCurrentInternalCatalog().getDbOrMetaException("mv_analyzer")
                .getTableOrMetaException("rollup_column_docs");
        MaterializedIndexMeta meta = table.getIndexMetaByIndexId(table.getIndexIdByName("rollup_column"));
        Column hit = meta.getSchema().get(1);
        Expr created = hit.getDefineExpr();
        meta.parseStmt();
        Assertions.assertSame(created, hit.getDefineExpr());
        planInsert(insert);

        // After a restart nothing holds the created expression, so the saved SQL binds MATCH options.
        hit.setDefineExpr(null);
        meta.parseStmt();
        assertInsertRejected(insert);

        // A UDF call is stored by name and binds again on every load.
        List<SlotRef> slots = new ArrayList<>();
        hit.getDefineExpr().collect(SlotRef.class, slots);
        hit.setDefineExpr(new FunctionCallExpr("match_any", List.of(slots.get(0), new StringLiteral("app"),
                new StringLiteral("{\"search_analyzer\":\"standard\"}")), true));
        assertInsertRejected(insert);
    }

    private void assertInsertRejected(String insert) {
        AnalysisException error = Assertions.assertThrows(AnalysisException.class, () -> planInsert(insert));
        Assertions.assertTrue(error.getMessage().contains(ERROR), error.getMessage());
    }

    @Test
    void pendingRollupReplayCancelsFilterThatRebindsToMatchOptions() throws Exception {
        long dbId = Env.getCurrentInternalCatalog().getDbOrMetaException("mv_analyzer").getId();
        String sql = "CREATE MATERIALIZED VIEW pending_alias AS SELECT id AS doc_id FROM docs WHERE " + MATCH;
        RollupJobV2 job = AlterJobV2Factory.createRollupJobV2("", 1, dbId, 1, "docs", 1, 1, 1, "docs",
                "pending_alias", new ArrayList<>(), null, 1, 1, KeysType.DUP_KEYS, (short) 1,
                new OriginStatement(sql, 0), null);
        Assertions.assertEquals(JobState.PENDING, job.getJobState());
        try {
            job.gsonPostProcess();
        } finally {
            connectContext.setThreadLocalInfo();
        }
        Assertions.assertEquals(JobState.CANCELLED, job.getJobState());
    }

    private void planInsert(String sql) {
        StatementContext statement = createStatementCtx(sql);
        LogicalPlan plan = ((InsertIntoTableCommand) new NereidsParser().parseSingle(sql)).getLogicalQuery();
        new NereidsPlanner(statement).planWithLock(plan, PhysicalProperties.ANY, ExplainLevel.ANALYZED_PLAN);
    }

    @Test
    void replayPreservesLegacyFilterWithoutBackendConstantFolding() throws Exception {
        String sql = "CREATE MATERIALIZED VIEW sync_mv AS SELECT id AS doc_id FROM docs "
                + "WHERE SEARCH('body:app', regexp_replace('{XXX}', 'XXX', ''))";
        createStatementCtx(sql);
        SessionVariable session = connectContext.getSessionVariable();
        try {
            connectContext.setSessionVariable(VariableMgr.cloneSessionVariable(session));
            connectContext.getSessionVariable().setEnableFoldConstantByBe(false);
            CreateMaterializedViewCommand command =
                    (CreateMaterializedViewCommand) new NereidsParser().parseSingle(sql);
            command.analyzeDefinition(connectContext);
            Assertions.assertNotNull(command.getWhereClauseItem());
            Assertions.assertNotNull(command.getWhereClauseItem().getDefineExpr());
        } finally {
            connectContext.setSessionVariable(session);
        }
    }

    @Test
    void asyncViewChecksCteEvenWhenNondeterministicFunctionsAreAllowed() throws Exception {
        validateAsync(LEGACY_SEARCH);
        AnalysisException error = Assertions.assertThrows(AnalysisException.class, () -> validateAsync(SEARCH));
        Assertions.assertTrue(error.getMessage().contains(ERROR), error.getMessage());
    }

    private void validateAsync(String predicate) throws Exception {
        String sql = "CREATE MATERIALIZED VIEW async_mv BUILD DEFERRED REFRESH COMPLETE ON MANUAL "
                + "DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num' = '1', "
                + "'enable_nondeterministic_function' = 'true') AS WITH filtered AS "
                + "(SELECT id FROM docs WHERE " + predicate + ") SELECT id FROM filtered";
        createStatementCtx(sql);
        SessionVariable session = connectContext.getSessionVariable();
        try {
            connectContext.setSessionVariable(VariableMgr.cloneSessionVariable(session));
            ((CreateMTMVCommand) new NereidsParser().parseSingle(sql)).getCreateMTMVInfo().analyze(connectContext);
        } finally {
            connectContext.setSessionVariable(session);
        }
    }

    @Test
    void subqueryComparisonCannotHideMatchOptions() {
        String predicate = MATCH + " IN (SELECT id > 0 FROM hits)";
        AnalysisException error = Assertions.assertThrows(AnalysisException.class, () -> validateAsync(predicate));
        Assertions.assertTrue(error.getMessage().contains(ERROR), error.getMessage());
        assertRewriteHook(false, "SELECT id FROM docs WHERE " + predicate);
    }

    @Test
    void searchOptionsCanBecomeConstantDuringRewrite() throws Exception {
        String legacy = "SEARCH('body:app', IF(id = 1, '{}', '{}'))";
        String options = "'{\"search_analyzer\":\"standard\"}'";
        String optIn = "SEARCH('body:app', IF(id = 1, " + options + ", " + options + "))";
        assertRewriteHook(true, "SELECT id FROM docs WHERE " + legacy);
        assertRewriteHook(false, "SELECT id FROM docs WHERE " + optIn);
        validateAsync(legacy);
        AnalysisException error = Assertions.assertThrows(AnalysisException.class, () -> validateAsync(optIn));
        Assertions.assertTrue(error.getMessage().contains(ERROR), error.getMessage());
    }

    @Test
    void asyncSearchRespectsLateFoldingAndAllConditionalResults() throws Exception {
        String optIn = "'{\"search_analyzer\":\"standard\"}'";
        String legacy = "'{\"mode\":\"standard\"}'";
        validateAsync("SEARCH('body:app', IF(id <=> id, '{}', " + legacy + "))");
        validateAsync("SEARCH('body:app', IF(CURRENT_DATE() < DATE '2099-01-01', '{}', " + legacy + "))");
        String dynamic = "SEARCH('body:app', IF(CURRENT_DATE() < DATE '2099-01-01', '{}', " + optIn + "))";
        AnalysisException error = Assertions.assertThrows(AnalysisException.class, () -> validateAsync(dynamic));
        Assertions.assertTrue(error.getMessage().contains(ERROR), error.getMessage());
    }

    @Test
    void asyncSearchTriesEachChoiceInTheCompleteOptions() throws Exception {
        String choice = "IF(CURRENT_DATE() < DATE '2099-01-01', 'mode', %s)";
        String wrapped = "SEARCH('body:app', CONCAT('{\"', " + choice + ", '\":\"standard\"}'))";
        validateAsync(String.format(wrapped, "'default_operator'"));
        String optIn = String.format(wrapped, "'search_analyzer'");
        AnalysisException error = Assertions.assertThrows(AnalysisException.class, () -> validateAsync(optIn));
        Assertions.assertTrue(error.getMessage().contains(ERROR), error.getMessage());
        assertRewriteHook(false, "SELECT id FROM docs WHERE " + optIn);
        String nested = String.format(wrapped, "COALESCE(NULL, " + String.format(choice, "'search_analyzer'") + ")");
        assertRewriteHook(false, "SELECT id FROM docs WHERE " + nested);
        assertRewriteHook(true, "SELECT id FROM docs WHERE " + String.format(wrapped, "'default_operator'"));
        assertSyncAnalyzerRejected(wrapped.replace("CURRENT_DATE() < DATE '2099-01-01'", "TRUE")
                .replace("%s", "'search_analyzer'"));
    }

    @Test
    void unfoldableChangingOptionsAreRejectedAtBinding() {
        // Options that the FE cannot fold, such as ELT over today's date, never reach the view check.
        String predicate = "SEARCH('body:app', CONCAT('{\"', ELT(LEAST(DAYOFMONTH(CURRENT_DATE()), 1), "
                + "'mode', 'search_analyzer'), '\":\"standard\"}'))";
        AnalysisException error = Assertions.assertThrows(AnalysisException.class, () -> validateAsync(predicate));
        Assertions.assertTrue(error.getMessage().contains("constant JSON string"), error.getMessage());
    }

    @Test
    void tooManyOptionChoicesCountAsOptions() {
        String options = "'{}'";
        for (int i = 1; i <= 8; i++) {
            options = "CONCAT(IF(CURRENT_DATE() < DATE '2099-01-0" + i + "', ' ', ''), " + options + ")";
        }
        String predicate = "SEARCH('body:app', " + options + ")";
        assertRewriteHook(false, "SELECT id FROM docs WHERE " + predicate);
        Assertions.assertThrows(AnalysisException.class, () -> validateAsync(predicate));
        // A view saved before the options existed must stay refreshable.
        assertRefreshAllowed(predicate);
    }

    @Test
    void prunedSearchPredicatesStillCount() {
        String inSubquery = SEARCH + " IN (SELECT id > 0 FROM hits WHERE 1 = 0)";
        for (String predicate : new String[] {"TRUE OR " + SEARCH, inSubquery}) {
            AnalysisException error = Assertions.assertThrows(AnalysisException.class, () -> validateAsync(predicate));
            Assertions.assertTrue(error.getMessage().contains(ERROR), error.getMessage());
            assertRewriteHook(false, "SELECT id FROM docs WHERE " + predicate);
        }
    }

    @Test
    void refreshRechecksOptionsAfterParsingStoredSql() {
        assertRefreshAllowed(LEGACY_SEARCH);
        AnalysisException error = Assertions.assertThrows(AnalysisException.class, () -> assertRefreshAllowed(SEARCH));
        Assertions.assertTrue(error.getMessage().contains(ERROR), error.getMessage());
    }

    private void assertRefreshAllowed(String predicate) {
        String sql = "SELECT id FROM docs WHERE " + predicate;
        StatementContext statement = createStatementCtx(sql);
        statement.setMvRefreshPredicates(Collections.emptyMap());
        LogicalPlan plan = new NereidsParser().parseSingle(sql);
        new NereidsPlanner(statement).planWithLock(plan, PhysicalProperties.ANY, ExplainLevel.REWRITTEN_PLAN);
    }

    @Test
    void flightPrepareDoesNotNeedAnOptionsValue() {
        String sql = "SELECT id FROM docs WHERE SEARCH('body:app', CAST(? AS STRING))";
        StatementContext statement = createStatementCtx(sql);
        LogicalPlan plan = new NereidsParser().parseSingle(sql);
        PlaceholderId id = new PlaceholderId(0);
        statement.setPrepareStage(true);
        statement.getIdToPlaceholderRealExpr().put(id, new FlightSqlPlaceholder(id, StringType.INSTANCE));
        boolean wasQuery = connectContext.getState().isQuery();
        try {
            connectContext.getState().setIsQuery(true);
            new NereidsPlanner(statement).planWithLock(plan, PhysicalProperties.ANY, ExplainLevel.ANALYZED_PLAN);
            Assertions.assertTrue(MaterializedViewUtils.containMaterializedViewHook(statement));
        } finally {
            connectContext.getState().setIsQuery(wasQuery);
        }
    }

    @Test
    void rewriteChecksWholeStatementBeforeMatchProjectionPushdown() {
        assertRewriteHook(false, "SELECT id FROM docs UNION ALL SELECT id FROM docs WHERE " + MATCH);
        assertRewriteHook(false, "SELECT MATCH_ANY(body, 'app', '{\"index_analyzer\":\"standard\"}') FROM docs");
        assertRewriteHook(false, "SELECT id FROM docs WHERE " + SEARCH);
        assertRewriteHook(false, "SELECT id FROM docs WHERE SEARCH('body:app', "
                + "concat('{\"search_analyzer\":', '\"standard\"}'))");
        assertRewriteHook(true, "SELECT id FROM docs WHERE " + LEGACY_MATCH);
        assertRewriteHook(true, "SELECT id FROM docs WHERE " + LEGACY_SEARCH);
        assertRewriteHook(true, "SELECT id FROM docs WHERE SEARCH(concat('body:', 'app'), "
                + "concat('{\"mode\":', '\"standard\"}'))");
    }

    @Test
    void insertSelectHonorsTheSameRestriction() {
        String prefix = "INSERT INTO hits SELECT id FROM docs WHERE ";
        assertRewriteHook(false, prefix + MATCH);
        assertRewriteHook(false, prefix + SEARCH);
        assertRewriteHook(true, prefix + LEGACY_MATCH);
    }

    private void assertRewriteHook(boolean expected, String sql) {
        StatementContext statement = createStatementCtx(sql);
        LogicalPlan plan = new NereidsParser().parseSingle(sql);
        boolean insert = plan instanceof InsertIntoTableCommand;
        boolean wasQuery = connectContext.getState().isQuery();
        if (insert) {
            plan = ((InsertIntoTableCommand) plan).getLogicalQuery();
        }
        try {
            connectContext.getState().setIsQuery(!insert);
            new NereidsPlanner(statement).planWithLock(plan, PhysicalProperties.ANY, ExplainLevel.REWRITTEN_PLAN);
            Assertions.assertEquals(expected, MaterializedViewUtils.containMaterializedViewHook(statement), sql);
        } finally {
            connectContext.getState().setIsQuery(wasQuery);
        }
    }
}
