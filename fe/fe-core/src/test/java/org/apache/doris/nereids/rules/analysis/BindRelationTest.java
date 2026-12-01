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

import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.datasource.systable.NativeSysTable;
import org.apache.doris.datasource.systable.SysTable;
import org.apache.doris.datasource.systable.TvfSysTable;
import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.analyzer.UnboundRelation;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.pattern.GeneratedPlanPatterns;
import org.apache.doris.nereids.properties.PhysicalProperties;
import org.apache.doris.nereids.rules.RulePromise;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Properties;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.expressions.functions.table.Numbers;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.PlanType;
import org.apache.doris.nereids.trees.plans.logical.LogicalAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalSchemaScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalSubQueryAlias;
import org.apache.doris.nereids.trees.plans.visitor.DefaultPlanVisitor;
import org.apache.doris.nereids.util.PlanChecker;
import org.apache.doris.nereids.util.PlanRewriter;
import org.apache.doris.qe.OriginStatement;
import org.apache.doris.utframe.TestWithFeService;

import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

class BindRelationTest extends TestWithFeService implements GeneratedPlanPatterns {
    private static final String DB1 = "db1";
    private static final String DB2 = "db2";

    @Override
    protected void runBeforeAll() throws Exception {
        createDatabase(DB1);
        createTable("CREATE TABLE db1.t ( \n"
                + " \ta INT,\n"
                + " \tb VARCHAR\n"
                + ")ENGINE=OLAP\n"
                + "DISTRIBUTED BY HASH(`a`) BUCKETS 3\n"
                + "PROPERTIES (\"replication_num\"= \"1\");");
        createTable("CREATE TABLE db1.tagg ( \n"
                + " \ta INT,\n"
                + " \tb INT SUM\n"
                + ")ENGINE=OLAP AGGREGATE KEY(a)\n "
                + "DISTRIBUTED BY random BUCKETS 3\n"
                + "PROPERTIES (\"replication_num\"= \"1\");");
        connectContext.getSessionVariable().setDisableNereidsRules("PRUNE_EMPTY_PARTITION");
    }

    @Test
    void bindInCurrentDb() {
        connectContext.setDatabase(DEFAULT_CLUSTER_PREFIX + DB1);
        Plan plan = PlanRewriter.bottomUpRewrite(new UnboundRelation(StatementScopeIdGenerator.newRelationId(), ImmutableList.of("t")),
                connectContext, new BindRelation());

        Assertions.assertInstanceOf(LogicalOlapScan.class, plan);
        Assertions.assertEquals(
                ImmutableList.of("internal", DEFAULT_CLUSTER_PREFIX + DB1, "t"),
                ((LogicalOlapScan) plan).qualified());
    }

    @Test
    void bindByDbQualifier() {
        connectContext.setDatabase(DEFAULT_CLUSTER_PREFIX + DB2);
        Plan plan = PlanRewriter.bottomUpRewrite(new UnboundRelation(StatementScopeIdGenerator.newRelationId(), ImmutableList.of("db1", "t")),
                connectContext, new BindRelation());

        Assertions.assertInstanceOf(LogicalOlapScan.class, plan);
        Assertions.assertEquals(
                ImmutableList.of("internal", DEFAULT_CLUSTER_PREFIX + DB1, "t"),
                ((LogicalOlapScan) plan).qualified());
    }

    @Test
    void rejectIncrementalReadWithoutChangelog() {
        AnalysisException exception = Assertions.assertThrows(AnalysisException.class,
                () -> PlanChecker.from(connectContext)
                        .analyze("SELECT a, b, __DORIS_CHANGELOG_OP__ "
                                + "FROM db1.t@incr(\"incrementType\" = \"DETAIL\")"));

        Assertions.assertEquals("INCR query requires changelog enabled on base table.", exception.getMessage());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void systemTableBindingDisablesSqlCache(boolean nativeScan) {
        String systemTableName = "t$metadata";
        List<String> qualifiedName = List.of("internal", DB1, systemTableName);
        ExternalTable sourceTable = Mockito.mock(ExternalTable.class);
        SysTable systemTable;
        if (nativeScan) {
            NativeSysTable nativeTable = Mockito.mock(NativeSysTable.class);
            ExternalTable scanTable = Mockito.mock(ExternalTable.class);
            Mockito.when(nativeTable.createSysExternalTable(sourceTable)).thenReturn(scanTable);
            systemTable = nativeTable;
        } else {
            TvfSysTable tvfTable = Mockito.mock(TvfSysTable.class);
            Mockito.when(tvfTable.createFunction("internal", DB1, systemTableName))
                    .thenReturn(new Numbers(new Properties(Map.of("number", "1"))));
            systemTable = tvfTable;
        }
        Mockito.when(sourceTable.findSysTable(systemTableName)).thenReturn(Optional.of(systemTable));

        boolean previous = connectContext.getSessionVariable().isEnableSqlCache();
        connectContext.getSessionVariable().setEnableSqlCache(true);
        String sql = "SELECT * FROM internal.db1.`t$metadata`";
        try (StatementContext statement = new StatementContext(connectContext, new OriginStatement(sql, 0))) {
            statement.setTables(Map.of(qualifiedName, sourceTable));
            UnboundRelation relation = new UnboundRelation(statement.getNextRelationId(), qualifiedName);
            CascadesContext cascades = CascadesContext.initContext(statement, relation, PhysicalProperties.ANY);
            Assertions.assertTrue(statement.getSqlCacheContext().orElseThrow().supportSqlCache());

            Plan bound = new BindRelation().build().transform(relation, cascades).get(0);
            Assertions.assertEquals(nativeScan ? PlanType.LOGICAL_FILE_SCAN : PlanType.LOGICAL_TVF_RELATION,
                    bound.getType());
            Assertions.assertFalse(statement.getSqlCacheContext().orElseThrow().supportSqlCache());
        } finally {
            connectContext.getSessionVariable().setEnableSqlCache(previous);
        }
    }

    @Test
    void rejectOptionsOnUnsupportedTableType() {
        AnalysisException exception = Assertions.assertThrows(AnalysisException.class,
                () -> PlanChecker.from(connectContext)
                        .analyze("SELECT * FROM db1.t@options('scan.snapshot-id'='1')"));

        // WHY the wording differs from upstream ("only supported for Paimon tables"): post-cutover the gate
        // is a CONNECTOR CAPABILITY (SUPPORTS_SCAN_PARAM_OPTIONS), not a table class, so any connector may
        // declare it and naming paimon would be wrong. The rejection itself is what matters and must stay:
        // @options only reaches a connector through the MVCC pin path, so a table that never enters it would
        // silently drop the clause and answer a historical query with latest data.
        // MUTATION: dropping validateOptionsTarget -> no exception -> red.
        Assertions.assertEquals(
                "OPTIONS scan params are not supported for table t.", exception.getMessage());
    }

    @Test
    void rejectOptionsOnCteReference() {
        AnalysisException exception = Assertions.assertThrows(AnalysisException.class,
                () -> PlanChecker.from(connectContext)
                        .analyze("WITH c AS (SELECT * FROM db1.t) "
                                + "SELECT * FROM c@options('scan.snapshot-id'='1')"));

        Assertions.assertEquals(
                "Table scan parameters are not supported on CTE references.", exception.getMessage());
    }

    @Test
    void bindSchemaTable() {
        boolean originValue = connectContext.getSessionVariable().isFetchAllFeForSystemTable();
        try {
            connectContext.getSessionVariable().setFetchAllFeForSystemTable(true);
            // test table which should fetch all fe
            Plan plan = PlanRewriter.bottomUpRewrite(new UnboundRelation(StatementScopeIdGenerator.newRelationId(),
                            ImmutableList.of("information_schema", "sql_block_rule_status")),
                    connectContext, new BindRelation());
            Assertions.assertInstanceOf(LogicalAggregate.class, plan);
            Assertions.assertInstanceOf(LogicalSubQueryAlias.class, plan.child(0));
            Assertions.assertInstanceOf(LogicalSchemaScan.class, plan.child(0).child(0));
            // test table which should not fetch all fe
            plan = PlanRewriter.bottomUpRewrite(new UnboundRelation(StatementScopeIdGenerator.newRelationId(),
                            ImmutableList.of("information_schema", "tables")),
                    connectContext, new BindRelation());
            Assertions.assertInstanceOf(LogicalSubQueryAlias.class, plan);
            Assertions.assertInstanceOf(LogicalSchemaScan.class, plan.child(0));
            // test table which should fetch all fe but close session variable
            connectContext.getSessionVariable().setFetchAllFeForSystemTable(false);
            plan = PlanRewriter.bottomUpRewrite(new UnboundRelation(StatementScopeIdGenerator.newRelationId(),
                            ImmutableList.of("information_schema", "sql_block_rule_status")),
                    connectContext, new BindRelation());
            Assertions.assertInstanceOf(LogicalSubQueryAlias.class, plan);
            Assertions.assertInstanceOf(LogicalSchemaScan.class, plan.child(0));
        } finally {
            connectContext.getSessionVariable().setFetchAllFeForSystemTable(originValue);
        }
    }

    @Test
    void bindRandomAggTable() {
        connectContext.setDatabase(DEFAULT_CLUSTER_PREFIX + DB1);
        connectContext.getState().setIsQuery(true);
        Plan plan = PlanRewriter.bottomUpRewrite(new UnboundRelation(StatementScopeIdGenerator.newRelationId(), ImmutableList.of("tagg")),
                connectContext, new BindRelation());

        Assertions.assertInstanceOf(LogicalAggregate.class, plan);
        Assertions.assertEquals(
                ImmutableList.of("internal", DEFAULT_CLUSTER_PREFIX + DB1, "tagg"),
                plan.getOutput().get(0).getQualifier());
        Assertions.assertEquals(
                ImmutableList.of("internal", DEFAULT_CLUSTER_PREFIX + DB1, "tagg"),
                plan.getOutput().get(1).getQualifier());
    }

    @Test
    void testBindRandomAggTableExprIdSame() {
        connectContext.getSessionVariable().setDisableNereidsRules("PRUNE_EMPTY_PARTITION");
        connectContext.getState().setIsQuery(true);
        PlanChecker.from(connectContext)
                .checkPlannerResult("select * from db1.tagg",
                        planner -> {
                            List<Alias> collectedAlias = new ArrayList<>();
                            planner.getCascadesContext().getRewritePlan().accept(
                                    new DefaultPlanVisitor<Void, List<Alias>>() {
                                        @Override
                                        public Void visitLogicalAggregate(LogicalAggregate<? extends Plan> aggregate,
                                                List<Alias> context) {
                                            for (Expression expression : aggregate.getExpressions()) {
                                                collectedAlias.addAll(
                                                        expression.collectToList(Alias.class::isInstance));
                                            }
                                            return super.visitLogicalAggregate(aggregate, context);
                                        }
                                    }, collectedAlias);
                            for (Alias alias : collectedAlias) {
                                for (Expression child : alias.children()) {
                                    Set<ExprId> childExpressionSet =
                                            child.collectToSet(NamedExpression.class::isInstance).stream()
                                                    .map(expr -> ((NamedExpression) expr).getExprId())
                                                    .collect(Collectors.toSet());
                                    Assertions.assertFalse(childExpressionSet.contains(alias.getExprId()));
                                }
                            }
                        });
    }

    @Override
    public RulePromise defaultPromise() {
        return RulePromise.REWRITE;
    }
}
