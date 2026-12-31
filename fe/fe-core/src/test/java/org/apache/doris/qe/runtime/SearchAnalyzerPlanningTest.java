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
import org.apache.doris.nereids.trees.expressions.Match;
import org.apache.doris.nereids.trees.expressions.functions.udf.AliasUdf;
import org.apache.doris.nereids.trees.expressions.functions.udf.AliasUdfBuilder;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.distribute.worker.BackendWorker;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.util.PlanChecker;
import org.apache.doris.qe.Coordinator;
import org.apache.doris.qe.CoordinatorContext;
import org.apache.doris.qe.NereidsCoordinator;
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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;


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

    // The 4.1 statement context does not record alias UDFs, so check what the call bound to.
    private static boolean bindsMatch(NereidsPlanner planner) {
        return planner.getPhysicalPlan().anyMatch(node -> ((Plan) node).getExpressions().stream()
                .anyMatch(expr -> expr.containsType(Match.class)));
    }

    @Test
    void existingMatchAliasesRespectRegistryPrecedence() throws Exception {
        boolean previous = connectContext.getSessionVariable().preferUdfOverBuiltin;
        try {
            for (String name : ImmutableList.of("match_any", "match_all")) {
                createFunction("CREATE ALIAS FUNCTION " + name
                        + "(INT,INT,INT) WITH PARAMETER(x,y,z) AS greatest(x,y,z)");
                for (boolean preferUdf : ImmutableList.of(false, true)) {
                    connectContext.getSessionVariable().preferUdfOverBuiltin = preferUdf;
                    NereidsPlanner udf = PlanChecker.from(connectContext).plan("SELECT " + name + "(1,2,3)");
                    Assertions.assertFalse(bindsMatch(udf));
                }
            }
        } finally {
            connectContext.getSessionVariable().preferUdfOverBuiltin = previous;
            for (String name : ImmutableList.of("match_any", "match_all")) {
                executeSql("DROP FUNCTION IF EXISTS " + name + "(INT,INT,INT)");
            }
        }
    }

    @Test
    void existingStringAliasesKeepTheirThreeArgumentCalls() throws Exception {
        boolean previous = connectContext.getSessionVariable().preferUdfOverBuiltin;
        try {
            for (String name : ImmutableList.of("match_any", "match_all")) {
                createFunction("CREATE ALIAS FUNCTION " + name + "(STRING,STRING,STRING) "
                        + "WITH PARAMETER(x,y,z) AS concat(x,y,z)");
                for (boolean preferUdf : ImmutableList.of(false, true)) {
                    connectContext.getSessionVariable().preferUdfOverBuiltin = preferUdf;
                    for (String arg : ImmutableList.of("{\"search_analyzer\":\"standard\"}", "suffix")) {
                        String sql = "SELECT " + name + "(body,'app','" + arg + "') FROM docs";
                        NereidsPlanner planner = PlanChecker.from(connectContext).plan(sql);
                        Assertions.assertFalse(bindsMatch(planner), sql);
                        Assertions.assertFalse(planner.getStatementContext().hasSearchAnalyzerOptions(), sql);
                    }
                }
            }
        } finally {
            connectContext.getSessionVariable().preferUdfOverBuiltin = previous;
            for (String name : ImmutableList.of("match_any", "match_all")) {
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
        AliasUdf alias = new AliasUdf(name, ImmutableList.of(StringType.INSTANCE),
                new NereidsParser().parseExpression("not match_any(x,'app','{\"search_analyzer\":\"standard\"}')"),
                ImmutableList.of("x"), connectContext.getSessionVariable().getAffectQueryResultInPlanVariables());
        registry.addUdf(db, name, new AliasUdfBuilder(alias));
        try {
            NereidsPlanner planner = plan(name + "(body)");
            Assertions.assertTrue(bindsMatch(planner));
            Assertions.assertTrue(planner.getStatementContext().hasSearchAnalyzerOptions());
        } finally {
            registry.dropUdf(db, name, alias.getArgTypes());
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
        for (String predicate : ImmutableList.of("body MATCH 'app'", String.format(MATCH, "standard"),
                String.format(SEARCH, "standard"))) {
            String sql = "SELECT /*+ SET_VAR(disable_join_reorder=true) */ id FROM "
                    + "(SELECT id FROM docs WHERE " + predicate + ") d JOIN [broadcast] dim ON id=k";
            NereidsPlanner planner = PlanChecker.from(connectContext).plan(sql);
            CoordinatorContext context = new NereidsCoordinator(connectContext, planner, null).getCoordinatorContext();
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
            for (BackendWorker worker : ImmutableList.of(external, legacy)) {
                PipelineExecutionTaskBuilder.build(context, ImmutableMap.of(fresh, docs, worker, dim));
                if (optioned) {
                    assertRejected(context, worker, docs, 22);
                } else {
                    PipelineExecutionTaskBuilder.build(context, ImmutableMap.of(worker, docs));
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
                () -> PipelineExecutionTaskBuilder.build(context, ImmutableMap.of(worker, fragments)));
        Assertions.assertTrue(error.getMessage().contains("backend " + id), error.getMessage());
    }

    @Test
    void withdrawnSupportRejectsAnalyzerExpressions() throws Exception {
        NereidsPlanner planner = plan(String.format(MATCH, "standard"));
        CoordinatorContext context = new NereidsCoordinator(connectContext, planner, null).getCoordinatorContext();
        TPipelineFragmentParamsList fragments = ThriftPlansBuilder.plansToThrift(context).values().iterator().next();
        Assertions.assertTrue(hasAnalyzerPredicate(fragments));
        Backend backend = new Backend(1, "127.0.0.1", 9050);
        BackendWorker worker = new BackendWorker(InternalCatalog.INTERNAL_CATALOG_ID, backend);
        BackendHbResponse heartbeat = heartbeat();
        backend.handleHbResponse(heartbeat, false);
        PipelineExecutionTaskBuilder.build(context, ImmutableMap.of(worker, fragments));
        heartbeat.setSearchAnalyzerSupported(false);
        backend.handleHbResponse(heartbeat, false);
        Assertions.assertTrue(backend.isAlive());
        assertRejected(context, worker, fragments, 1);
    }

    @Test
    void deletionWaitsForTheSupportCheck() {
        // The fixture backends never report support.
        SearchAnalyzerSupport.checkBeforeDelete(plan("body MATCH 'app'"));
        for (String predicate : ImmutableList.of(MATCH, SEARCH)) {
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
        for (String filter : ImmutableList.of(String.format(MATCH, "standard"), "id > 1 AND NOT "
                + String.format(SEARCH, "standard"), "Match_All(body, 'app', '{\"index_analyzer\":\"standard\"}')",
                "SEARCH('body:app', CONCAT('{\"search_analyzer\":', '\"standard\"}'))")) {
            Expression parsed = new NereidsParser().parseExpression(filter);
            SearchAnalyzerSupport.checkBeforeDelete(parsed, ImmutableList.of(supported, dead));
            IllegalStateException error = Assertions.assertThrows(IllegalStateException.class,
                    () -> SearchAnalyzerSupport.checkBeforeDelete(parsed, ImmutableList.of(supported, unsupported)),
                    filter);
            Assertions.assertTrue(error.getMessage().contains("backend 2"), error.getMessage());
        }
        for (String filter : ImmutableList.of("body MATCH 'app'", "SEARCH('body:app')", "SEARCH('body:app', '{}')",
                "SEARCH('body:app', CONCAT('{', '}'))")) {
            SearchAnalyzerSupport.checkBeforeDelete(new NereidsParser().parseExpression(filter),
                    ImmutableList.of(unsupported));
        }
    }

    @Test
    void legacyCoordinatorChecksSupport() {
        boolean previous = connectContext.getSessionVariable().isEnableNereidsDistributePlanner();
        connectContext.getSessionVariable().setEnableNereidsDistributePlanner(false);
        try {
            NereidsPlanner planner = plan(String.format(MATCH, "standard"));
            Assertions.assertNull(planner.getDistributedPlans());
            Assertions.assertThrows(IllegalStateException.class,
                    () -> SearchAnalyzerSupport.checkBeforeDelete(planner));
            IllegalStateException error = Assertions.assertThrows(IllegalStateException.class,
                    () -> new Coordinator(connectContext, planner, null).exec());
            Assertions.assertTrue(error.getMessage().contains("upgraded backend"), error.getMessage());
        } finally {
            connectContext.getSessionVariable().setEnableNereidsDistributePlanner(previous);
        }
    }

    @Test
    void charColumnsAcceptAnalyzerOptions() {
        for (String predicate : ImmutableList.of(MATCH, SEARCH)) {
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
    void builtinMatchWithOptionsSkipsSqlCache() {
        // A later same-name UDF can take over the binding, so the result is never cached.
        assertCacheable(String.format(MATCH, "standard"), false);
        assertCacheable("match_any(body, 'app', '{\"search_analyzer\":\"standard\"}')", false);
        assertCacheable("match_all(body, 'app', '{\"search_analyzer\":\"standard\"}')", false);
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
    void droppingLocalOverloadCanExposeGlobalMatch() {
        FunctionRegistry registry = Env.getCurrentEnv().getFunctionRegistry();
        String db = connectContext.getDatabase();
        String name = "match_all";
        String predicate = "match_all(body, 'app', '{\"search_analyzer\":\"standard\"}')";
        AliasUdf global = new AliasUdf(name,
                ImmutableList.of(StringType.INSTANCE, StringType.INSTANCE, StringType.INSTANCE),
                new NereidsParser().parseExpression("starts_with(concat(x,y,z),'banana')"),
                ImmutableList.of("x", "y", "z"),
                connectContext.getSessionVariable().getAffectQueryResultInPlanVariables());
        AliasUdf local = new AliasUdf(name, ImmutableList.of(StringType.INSTANCE),
                new NereidsParser().parseExpression("lower(x)"),
                ImmutableList.of("x"), connectContext.getSessionVariable().getAffectQueryResultInPlanVariables());
        registry.addUdf(null, name, new AliasUdfBuilder(global));
        try {
            // The first non-empty scope wins even if none of its overloads has the requested arity.
            for (boolean dropDatabase : ImmutableList.of(false, true)) {
                registry.addUdf(db, name, new AliasUdfBuilder(local));
                NereidsPlanner planner = plan(predicate);
                Assertions.assertTrue(planner.getStatementContext().hasSearchAnalyzerOptions());
                Assertions.assertFalse(planner.getStatementContext().getSqlCacheContext().get()
                        .supportSqlCache());
                if (dropDatabase) {
                    registry.dropUdfByDb(db);
                } else {
                    registry.dropUdf(db, name, local.getArgTypes());
                }
                Assertions.assertFalse(bindsMatch(plan(predicate)));
            }
        } finally {
            // 4.1 cannot drop one overload after its database entry is gone.
            registry.dropUdfByDb(db);
            registry.dropUdf(null, name, global.getArgTypes());
        }
    }

    @Test
    void customPolicyVetoesAnOtherwiseCacheableQuery() {
        assertCacheable("body MATCH 'app'", true);
        assertCacheable(String.format(SEARCH, "standard"), true);
        assertCacheable(String.format(SEARCH, "planning_keyword"), false);
    }

    private void assertCacheable(String predicate, boolean expected) {
        NereidsPlanner planner = plan(predicate);
        SqlCacheContext cache = planner.getStatementContext().getSqlCacheContext().get();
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
