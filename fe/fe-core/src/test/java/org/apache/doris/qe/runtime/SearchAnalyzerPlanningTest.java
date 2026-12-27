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

package org.apache.doris.qe.runtime;

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.FunctionRegistry;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.common.Config;
import org.apache.doris.common.NereidsException;
import org.apache.doris.common.UserException;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.nereids.NereidsPlanner;
import org.apache.doris.nereids.SqlCacheContext;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.load.NereidsStreamLoadPlanner;
import org.apache.doris.nereids.load.NereidsStreamLoadTask;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.functions.udf.AliasUdf;
import org.apache.doris.nereids.trees.expressions.functions.udf.AliasUdfBuilder;
import org.apache.doris.nereids.trees.plans.distribute.worker.BackendWorker;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.util.PlanChecker;
import org.apache.doris.qe.Coordinator;
import org.apache.doris.qe.CoordinatorContext;
import org.apache.doris.qe.cache.CacheAnalyzer;
import org.apache.doris.resource.Tag;
import org.apache.doris.system.Backend;
import org.apache.doris.system.BackendHbResponse;
import org.apache.doris.thrift.TBackend;
import org.apache.doris.thrift.TExprNodeType;
import org.apache.doris.thrift.TFileCompressType;
import org.apache.doris.thrift.TFileFormatType;
import org.apache.doris.thrift.TFileType;
import org.apache.doris.thrift.TPipelineFragmentParams;
import org.apache.doris.thrift.TPipelineFragmentParamsList;
import org.apache.doris.thrift.TSearchAnalyzer;
import org.apache.doris.thrift.TStreamLoadPutRequest;
import org.apache.doris.thrift.TUniqueId;
import org.apache.doris.utframe.TestWithFeService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

class SearchAnalyzerPlanningTest extends TestWithFeService {
    private static final String SELECT = "SELECT id FROM docs WHERE ";
    private static final String MATCH = "MATCH(body, 'app', '{\"search_analyzer\":\"%s\"}')";
    private static final String SEARCH = "SEARCH('body:app', '{\"search_analyzer\":\"%s\"}')";

    @Override
    protected void runBeforeAll() throws Exception {
        createDatabaseAndUse("analyzer_planning");
        createTable("CREATE TABLE docs(id INT, body STRING, code CHAR(8), INDEX idx(body) USING INVERTED "
                + "PROPERTIES('parser'='standard'), INDEX idx_code(code) USING INVERTED "
                + "PROPERTIES('parser'='standard')) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 "
                + "PROPERTIES('replication_num'='1')");
        createTable("CREATE TABLE dim(k INT) DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 "
                + "PROPERTIES('replication_num'='1')");
        executeSql("CREATE INVERTED INDEX ANALYZER planning_keyword PROPERTIES('tokenizer'='keyword')");
        connectContext.getSessionVariable().setDisableNereidsRules("PRUNE_EMPTY_PARTITION");
        connectContext.getSessionVariable().setEnableSqlCache(true);
    }

    private NereidsPlanner plan(String predicate) {
        return PlanChecker.from(connectContext).plan(SELECT + predicate);
    }

    @Test
    void existingMatchAliasesRespectRegistryPrecedence() throws Exception {
        boolean previous = connectContext.getSessionVariable().preferUdfOverBuiltin;
        try {
            for (String name : List.of("match_any", "match_all")) {
                createFunction("CREATE ALIAS FUNCTION " + name
                        + "(INT,INT,INT) WITH PARAMETER(x,y,z) AS greatest(x,y,z)");
                for (boolean preferUdf : List.of(false, true)) {
                    connectContext.getSessionVariable().preferUdfOverBuiltin = preferUdf;
                    NereidsPlanner udf = PlanChecker.from(connectContext).plan("SELECT " + name + "(1,2,3)");
                    Assertions.assertTrue(udf.getStatementContext().hasAliasUdf());
                }
            }
        } finally {
            connectContext.getSessionVariable().preferUdfOverBuiltin = previous;
            for (String name : List.of("match_any", "match_all")) {
                executeSql("DROP FUNCTION IF EXISTS " + name + "(INT,INT,INT)");
            }
        }
    }

    @Test
    void existingStringAliasesKeepTheirThreeArgumentCalls() throws Exception {
        boolean previous = connectContext.getSessionVariable().preferUdfOverBuiltin;
        try {
            for (String name : List.of("match_any", "match_all")) {
                createFunction("CREATE ALIAS FUNCTION " + name + "(STRING,STRING,STRING) "
                        + "WITH PARAMETER(x,y,z) AS concat(x,y,z)");
                for (boolean preferUdf : List.of(false, true)) {
                    connectContext.getSessionVariable().preferUdfOverBuiltin = preferUdf;
                    for (String arg : List.of("{\"search_analyzer\":\"standard\"}", "suffix")) {
                        String sql = "SELECT " + name + "(body,'app','" + arg + "') FROM docs";
                        NereidsPlanner planner = PlanChecker.from(connectContext).plan(sql);
                        Assertions.assertTrue(planner.getStatementContext().hasAliasUdf(), sql);
                        Assertions.assertFalse(planner.getStatementContext().hasSearchAnalyzerOptions(), sql);
                    }
                }
            }
        } finally {
            connectContext.getSessionVariable().preferUdfOverBuiltin = previous;
            for (String name : List.of("match_any", "match_all")) {
                executeSql("DROP FUNCTION IF EXISTS " + name + "(STRING,STRING,STRING)");
            }
        }
    }

    @Test
    void expandedMatchOptionsReachTheCallingStatement() {
        // A saved alias can outlive the global UDF referenced by its unqualified function name.
        FunctionRegistry registry = Env.getCurrentEnv().getFunctionRegistry();
        String db = connectContext.getDatabase();
        String name = "wrapped_match";
        AliasUdf alias = new AliasUdf(name, List.of(StringType.INSTANCE),
                new NereidsParser().parseExpression("not match_any(x,'app','{\"search_analyzer\":\"standard\"}')"),
                List.of("x"), connectContext.getSessionVariable().getAffectQueryResultInPlanVariables());
        registry.addUdf(db, name, new AliasUdfBuilder(alias));
        try {
            NereidsPlanner planner = plan(name + "(body)");
            Assertions.assertTrue(planner.getStatementContext().hasAliasUdf());
            Assertions.assertTrue(planner.getStatementContext().hasSearchAnalyzerOptions());
        } finally {
            registry.dropUdf(db, name, alias.getArgTypes(), false);
        }
    }

    private BackendHbResponse heartbeat() {
        long now = System.currentTimeMillis() - 1;
        BackendHbResponse heartbeat = new BackendHbResponse(1, 9060, 8040, 8060, now, now,
                "fixture-version", Tag.VALUE_MIX, 0, 0, false, 8070);
        heartbeat.setSearchAnalyzerSupported(true);
        return heartbeat;
    }

    @Test
    void onlyRecipientsOfAnalyzerExpressionsNeedSupport() throws Exception {
        for (String predicate : List.of("body MATCH 'app'", String.format(MATCH, "standard"),
                String.format(SEARCH, "standard"))) {
            String sql = "SELECT /*+ SET_VAR(disable_join_reorder=true) */ id FROM "
                    + "(SELECT id FROM docs WHERE " + predicate + ") d JOIN [broadcast] dim ON id=k";
            NereidsPlanner planner = PlanChecker.from(connectContext).plan(sql);
            CoordinatorContext context = new Coordinator(connectContext, planner, null).getCoordinatorContext();
            boolean optioned = predicate.contains("search_analyzer");
            Assertions.assertEquals(optioned, context.requiresSearchAnalyzer);
            TPipelineFragmentParamsList docs = new TPipelineFragmentParamsList();
            TPipelineFragmentParamsList dim = new TPipelineFragmentParamsList();
            for (TPipelineFragmentParamsList params : ThriftPlansBuilder.plansToThrift(context).values()) {
                for (TPipelineFragmentParams fragment : params.getParamsList()) {
                    boolean dimension = fragment.getFragment().getPlan().getNodes().stream()
                            .anyMatch(n -> n.isSetOlapScanNode()
                                    && n.getOlapScanNode().getTableName().startsWith("dim"));
                    (dimension ? dim : docs).addToParamsList(fragment);
                }
            }
            Assertions.assertTrue(dim.getParamsListSize() > 0);
            Assertions.assertTrue(docs.getParamsListSize() > 0);
            Assertions.assertFalse(hasAnalyzerPredicate(dim));
            Assertions.assertEquals(optioned, hasAnalyzerPredicate(docs));

            Backend local = new Backend(1, "127.0.0.1", 9050);
            local.handleHbResponse(heartbeat(), false);
            Backend remote = Backend.fromThrift(new TBackend().setHost("127.0.0.1")
                    .setBrpcPort(8061).setId(22).setIsAlive(true).setBePort(9061));
            BackendWorker fresh = new BackendWorker(InternalCatalog.INTERNAL_CATALOG_ID, local);
            BackendWorker external = new BackendWorker(9, remote);
            BackendWorker legacy = new BackendWorker(InternalCatalog.INTERNAL_CATALOG_ID, remote);
            Assertions.assertTrue(local.isSearchAnalyzerSupported());
            Assertions.assertFalse(remote.isSearchAnalyzerSupported());
            for (BackendWorker worker : List.of(external, legacy)) {
                PipelineExecutionTaskBuilder.build(context, Map.of(fresh, docs, worker, dim));
                if (optioned) {
                    assertRejected(context, worker, docs, 22);
                } else {
                    PipelineExecutionTaskBuilder.build(context, Map.of(worker, docs));
                }
            }
            if (optioned) {
                assertRejected(context, new BackendWorker(9, local), docs, 1);
            }
        }
    }

    private boolean hasAnalyzerPredicate(TPipelineFragmentParamsList params) {
        return params.getParamsList().stream().flatMap(f -> f.getFragment().getPlan().getNodes().stream())
                .filter(node -> node.isSetConjuncts()).flatMap(node -> node.getConjuncts().stream())
                .flatMap(expr -> expr.getNodes().stream())
                .anyMatch(n -> n.getNodeType() == TExprNodeType.MATCH_PRED_WITH_OPTIONS
                        || n.getNodeType() == TExprNodeType.SEARCH_EXPR_WITH_ANALYZERS);
    }

    private void assertRejected(CoordinatorContext context, BackendWorker worker,
            TPipelineFragmentParamsList fragments, long id) {
        IllegalStateException error = Assertions.assertThrows(IllegalStateException.class,
                () -> PipelineExecutionTaskBuilder.build(context, Map.of(worker, fragments)));
        Assertions.assertTrue(error.getMessage().contains("backend " + id), error.getMessage());
    }

    @Test
    void withdrawnSupportRejectsAnalyzerExpressions() throws Exception {
        NereidsPlanner planner = plan(String.format(MATCH, "standard"));
        CoordinatorContext context = new Coordinator(connectContext, planner, null).getCoordinatorContext();
        TPipelineFragmentParamsList fragments = ThriftPlansBuilder.plansToThrift(context).values().iterator().next();
        Assertions.assertTrue(hasAnalyzerPredicate(fragments));
        Backend backend = new Backend(1, "127.0.0.1", 9050);
        BackendWorker worker = new BackendWorker(InternalCatalog.INTERNAL_CATALOG_ID, backend);
        BackendHbResponse heartbeat = heartbeat();
        backend.handleHbResponse(heartbeat, false);
        PipelineExecutionTaskBuilder.build(context, Map.of(worker, fragments));
        heartbeat.setSearchAnalyzerSupported(false);
        backend.handleHbResponse(heartbeat, false);
        Assertions.assertTrue(backend.isAlive());
        assertRejected(context, worker, fragments, 1);
    }

    @Test
    void deletionWaitsForTheSupportCheck() {
        // The fixture backends never report support.
        SearchAnalyzerSupport.checkBeforeDelete(plan("body MATCH 'app'"));
        for (String predicate : List.of(MATCH, SEARCH)) {
            NereidsPlanner planner = plan(String.format(predicate, "standard"));
            Assertions.assertThrows(IllegalStateException.class,
                    () -> SearchAnalyzerSupport.checkBeforeDelete(planner), predicate);
        }

        Backend supported = new Backend(1, "127.0.0.1", 9050);
        supported.handleHbResponse(heartbeat(), false);
        BackendHbResponse legacy = heartbeat();
        legacy.setSearchAnalyzerSupported(false);
        Backend unsupported = new Backend(2, "127.0.0.2", 9050);
        unsupported.handleHbResponse(legacy, false);
        Backend dead = new Backend(3, "127.0.0.3", 9050);
        dead.setAlive(false);
        for (String filter : List.of(String.format(MATCH, "standard"), "id > 1 AND NOT "
                + String.format(SEARCH, "standard"), "Match_All(body, 'app', '{\"index_analyzer\":\"standard\"}')",
                "SEARCH('body:app', CONCAT('{\"search_analyzer\":', '\"standard\"}'))")) {
            Expression parsed = new NereidsParser().parseExpression(filter);
            SearchAnalyzerSupport.checkBeforeDelete(parsed, List.of(supported, dead));
            IllegalStateException error = Assertions.assertThrows(IllegalStateException.class,
                    () -> SearchAnalyzerSupport.checkBeforeDelete(parsed, List.of(supported, unsupported)), filter);
            Assertions.assertTrue(error.getMessage().contains("backend 2"), error.getMessage());
        }
        for (String filter : List.of("body MATCH 'app'", "SEARCH('body:app')", "SEARCH('body:app', '{}')",
                "SEARCH('body:app', CONCAT('{', '}'))")) {
            SearchAnalyzerSupport.checkBeforeDelete(new NereidsParser().parseExpression(filter), List.of(unsupported));
        }
    }

    @Test
    void charColumnsAcceptAnalyzerOptions() {
        for (String predicate : List.of(MATCH, SEARCH)) {
            NereidsPlanner planner = plan(String.format(predicate, "standard").replace("body", "code"));
            Assertions.assertTrue(planner.getStatementContext().requiresSearchAnalyzer(), predicate);
        }
        NereidsException error = Assertions.assertThrows(NereidsException.class,
                () -> plan(String.format(MATCH, "standard").replace("body", "id")));
        Assertions.assertTrue(error.getMessage().contains("CHAR, VARCHAR or STRING"), error.getMessage());
    }

    @Test
    void unusedOptionsBranchMayReadAColumn() {
        NereidsPlanner planner = plan("MATCH(body, 'app', IF(TRUE, '{\"search_analyzer\":\"standard\"}', body))");
        Assertions.assertTrue(planner.getStatementContext().requiresSearchAnalyzer());
        NereidsException error = Assertions.assertThrows(NereidsException.class,
                () -> plan("MATCH(body, 'app', IF(id = 1, '{\"search_analyzer\":\"standard\"}', body))"));
        Assertions.assertTrue(error.getMessage().contains("constant JSON string"), error.getMessage());
    }

    @Test
    void oneStatementNeverMixesTwoGenerationsOfAPolicy() throws Exception {
        String create = "CREATE INVERTED INDEX ANALYZER planning_recreated PROPERTIES('tokenizer'='keyword')";
        String drop = "DROP INVERTED INDEX ANALYZER planning_recreated";
        executeSql(create);
        StatementContext statement = createStatementCtx("SELECT 1");
        TSearchAnalyzer first = statement.bindSearchAnalyzer("planning_recreated");
        Assertions.assertEquals(first, statement.bindSearchAnalyzer("Planning_Recreated"));
        executeSql(drop);
        executeSql(create);
        try {
            Assertions.assertSame(first, statement.bindSearchAnalyzer("planning_recreated"));
            AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                    () -> statement.bindSearchAnalyzer("PLANNING_RECREATED"));
            Assertions.assertTrue(error.getMessage().contains("changed during planning"), error.getMessage());
        } finally {
            executeSql(drop);
        }
    }

    @Test
    void matchCacheTracksMissingUdfsInBothScopes() {
        FunctionRegistry registry = Env.getCurrentEnv().getFunctionRegistry();
        String db = connectContext.getDatabase();
        String name = "match_any";
        String predicate = "MaTcH_AnY(body, 'app', '{\"search_analyzer\":\"standard\"}')";
        SqlCacheContext builtin = plan(predicate).getStatementContext().getSqlCacheContext().orElseThrow();
        SqlCacheContext unrelated = plan("body MATCH 'app'").getStatementContext().getSqlCacheContext().orElseThrow();
        Assertions.assertTrue(builtin.supportSqlCache());
        Assertions.assertTrue(builtin.metadataVersionsMatch());
        AliasUdf alias = new AliasUdf(name, List.of(StringType.INSTANCE, StringType.INSTANCE, StringType.INSTANCE),
                new NereidsParser().parseExpression("starts_with(concat(x,y,z),'banana')"),
                List.of("x", "y", "z"), connectContext.getSessionVariable().getAffectQueryResultInPlanVariables());
        AliasUdfBuilder builder = new AliasUdfBuilder(alias);
        String otherDb = db + "_other";
        try {
            registry.addUdf(otherDb, name, builder);
            Assertions.assertTrue(builtin.metadataVersionsMatch());
            registry.addUdf(null, name, builder);
            // The same dependency check protects both a hit and a query publishing after CREATE.
            Assertions.assertFalse(builtin.metadataVersionsMatch());
            Assertions.assertTrue(unrelated.metadataVersionsMatch());
            registry.dropUdf(null, name, alias.getArgTypes(), false);
            Assertions.assertFalse(builtin.metadataVersionsMatch());

            SqlCacheContext fresh = plan(predicate).getStatementContext().getSqlCacheContext().orElseThrow();
            Assertions.assertTrue(fresh.metadataVersionsMatch());
            registry.addUdf(db, name, builder);
            Assertions.assertFalse(fresh.metadataVersionsMatch());
            Assertions.assertTrue(unrelated.metadataVersionsMatch());
        } finally {
            registry.dropUdf(db, name, alias.getArgTypes(), false);
            registry.dropUdf(null, name, alias.getArgTypes(), false);
            registry.dropUdfByDb(otherDb);
        }
    }

    @Test
    void directStreamLoadRejectsAnalyzerOptions() throws Exception {
        // A VARCHAR file column needs no cast, so the WHERE slot keeps the indexed table column.
        createTable("CREATE TABLE load_docs(id INT, body VARCHAR(64), INDEX idx(body) USING INVERTED "
                + "PROPERTIES('parser'='standard')) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 "
                + "PROPERTIES('replication_num'='1')");
        Database db = Env.getCurrentInternalCatalog().getDbOrMetaException("analyzer_planning");
        OlapTable table = (OlapTable) db.getTableOrMetaException("load_docs");
        new NereidsStreamLoadPlanner(db, table, streamLoadTask("body MATCH 'app'")).plan(new TUniqueId(1, 2));
        NereidsStreamLoadPlanner planner = new NereidsStreamLoadPlanner(db, table,
                streamLoadTask(String.format(MATCH, "standard")));
        AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                () -> planner.plan(new TUniqueId(1, 3)));
        Assertions.assertTrue(error.getMessage().contains("not supported in load"), error.getMessage());
    }

    private static NereidsStreamLoadTask streamLoadTask(String where) throws UserException {
        TStreamLoadPutRequest request = new TStreamLoadPutRequest();
        request.setLoadId(new TUniqueId(1, 2));
        request.setTxnId(3);
        request.setFileType(TFileType.FILE_STREAM);
        request.setFormatType(TFileFormatType.FORMAT_CSV_PLAIN);
        request.setCompressType(TFileCompressType.UNKNOWN);
        request.setWhere(where);
        return NereidsStreamLoadTask.fromTStreamLoadPutRequest(request);
    }

    @Test
    void cacheTracksUdfsHiddenByDatabasePrivilege() throws Exception {
        FunctionRegistry registry = Env.getCurrentEnv().getFunctionRegistry();
        String db = connectContext.getDatabase();
        String user = "analyzer_table_reader";
        addUser(user, true);
        grantPriv("GRANT SELECT_PRIV ON analyzer_planning.docs TO '" + user + "'@'%'");
        UserIdentity previousUser = connectContext.getCurrentUserIdentity();
        boolean previousPreference = connectContext.getSessionVariable().preferUdfOverBuiltin;
        String options = "'{\"search_analyzer\":\"standard\"}'";
        try {
            useUser(user);
            for (boolean preferUdf : List.of(false, true)) {
                connectContext.getSessionVariable().preferUdfOverBuiltin = preferUdf;
                // LOWER looks up UDFs only when they take precedence. MATCH options always do.
                String name = preferUdf ? "lower" : "match_any";
                String predicate = preferUdf ? "LOWER(body) = 'app'" : "match_any(body, 'app', " + options + ")";
                AliasUdf alias = new AliasUdf(name, List.of(StringType.INSTANCE),
                        new NereidsParser().parseExpression("upper(x)"), List.of("x"),
                        connectContext.getSessionVariable().getAffectQueryResultInPlanVariables());
                SqlCacheContext cache = plan(predicate).getStatementContext().getSqlCacheContext().orElseThrow();
                Assertions.assertTrue(cache.supportSqlCache(), predicate);
                Assertions.assertTrue(cache.metadataVersionsMatch(), predicate);
                registry.addUdf(db, name, new AliasUdfBuilder(alias));
                try {
                    // A later grant would expose the alias to this reader without changing its version.
                    Assertions.assertFalse(cache.metadataVersionsMatch(), predicate);
                    Assertions.assertFalse(plan(predicate).getStatementContext().getSqlCacheContext().orElseThrow()
                            .supportSqlCache(), predicate);
                } finally {
                    registry.dropUdf(db, name, alias.getArgTypes(), false);
                }
            }
        } finally {
            connectContext.getSessionVariable().preferUdfOverBuiltin = previousPreference;
            connectContext.setCurrentUserIdentity(previousUser);
        }
    }

    @Test
    void droppingLocalOverloadCanExposeGlobalMatch() {
        FunctionRegistry registry = Env.getCurrentEnv().getFunctionRegistry();
        String db = connectContext.getDatabase();
        String name = "match_all";
        String predicate = "match_all(body, 'app', '{\"search_analyzer\":\"standard\"}')";
        AliasUdf global = new AliasUdf(name, List.of(StringType.INSTANCE, StringType.INSTANCE, StringType.INSTANCE),
                new NereidsParser().parseExpression("starts_with(concat(x,y,z),'banana')"),
                List.of("x", "y", "z"), connectContext.getSessionVariable().getAffectQueryResultInPlanVariables());
        AliasUdf local = new AliasUdf(name, List.of(StringType.INSTANCE),
                new NereidsParser().parseExpression("lower(x)"),
                List.of("x"), connectContext.getSessionVariable().getAffectQueryResultInPlanVariables());
        registry.addUdf(null, name, new AliasUdfBuilder(global));
        try {
            // The first non-empty scope wins even if none of its overloads has the requested arity.
            for (boolean dropDatabase : List.of(false, true)) {
                registry.addUdf(db, name, new AliasUdfBuilder(local));
                NereidsPlanner planner = plan(predicate);
                Assertions.assertTrue(planner.getStatementContext().hasSearchAnalyzerOptions());
                SqlCacheContext cache = planner.getStatementContext().getSqlCacheContext().orElseThrow();
                Assertions.assertTrue(cache.metadataVersionsMatch());
                if (dropDatabase) {
                    registry.dropUdfByDb(db);
                } else {
                    registry.dropUdf(db, name, local.getArgTypes(), false);
                }
                Assertions.assertFalse(cache.metadataVersionsMatch());
                Assertions.assertTrue(plan(predicate).getStatementContext().hasAliasUdf());
            }
        } finally {
            registry.dropUdf(db, name, local.getArgTypes(), false);
            registry.dropUdf(null, name, global.getArgTypes(), false);
        }
    }

    @Test
    void customPolicyVetoesAnOtherwiseCacheableQuery() {
        assertCacheable("body MATCH 'app'", true);
        for (String predicate : List.of(MATCH, SEARCH)) {
            assertCacheable(String.format(predicate, "standard"), true);
            assertCacheable(String.format(predicate, "planning_keyword"), false);
        }
    }

    private void assertCacheable(String predicate, boolean expected) {
        NereidsPlanner planner = plan(predicate);
        SqlCacheContext cache = planner.getStatementContext().getSqlCacheContext().orElseThrow();
        Assertions.assertEquals(!expected, cache.containsCannotProcessExpression(), predicate);
        Assertions.assertEquals(expected, cache.supportSqlCache(), predicate);
        CacheAnalyzer analyzer = new CacheAnalyzer(connectContext,
                planner.getStatementContext().getParsedStatement(), planner);
        // Move past the table version quiet period for both the control and the custom policy.
        long now = System.currentTimeMillis() + Config.cache_last_version_interval_second * 1000L;
        analyzer.checkCacheModeForNereids(now);
        Assertions.assertEquals(expected ? CacheAnalyzer.CacheMode.Sql : CacheAnalyzer.CacheMode.NoNeed,
                analyzer.getCacheMode(), predicate);
    }
}
