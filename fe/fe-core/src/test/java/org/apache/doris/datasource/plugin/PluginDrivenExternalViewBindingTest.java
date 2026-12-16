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

package org.apache.doris.datasource.plugin;

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.authorization.DataMaskSpec;
import org.apache.doris.authorization.RowFilterSpec;
import org.apache.doris.catalog.Env;
import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.ConnectorViewDefinition;
import org.apache.doris.connector.spi.ConnectorViewMetadata;
import org.apache.doris.datasource.ExternalView;
import org.apache.doris.datasource.mvcc.PluginDrivenMvccExternalTable;
import org.apache.doris.mysql.privilege.AccessControllerManager;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.rules.rewrite.CheckPrivileges;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalSort;
import org.apache.doris.nereids.trees.plans.logical.LogicalSubQueryAlias;
import org.apache.doris.nereids.trees.plans.logical.LogicalView;
import org.apache.doris.nereids.util.PlanChecker;
import org.apache.doris.utframe.TestWithFeService;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/** Exercise the real binder and body tables with a controlled connector view definition. */
public class PluginDrivenExternalViewBindingTest extends TestWithFeService {
    private static final String VIEW_DB = "external_view_store";
    private static final String CALLER_DB = "external_view_caller";

    @Override
    protected void runBeforeAll() throws Exception {
        createDatabase(VIEW_DB);
        createDatabase(CALLER_DB);
        createTable("CREATE TABLE " + VIEW_DB + ".t (x INT, y INT) "
                + "DISTRIBUTED BY HASH(x) BUCKETS 1 PROPERTIES ('replication_num'='1')");
    }

    @Override
    protected void runBeforeEach() {
        connectContext.changeDefaultCatalog("internal");
        connectContext.setDatabase(CALLER_DB);
        connectContext.getState().setIsQuery(true);
    }

    @Test
    public void declaredRenameIsVisibleAndOldNameIsRejected() {
        Fixture f = new Fixture("SELECT x FROM t", "declared_name");
        Assertions.assertEquals(Collections.singletonList("declared_name"),
                names(f.query("SELECT declared_name FROM " + VIEW_DB + ".v").analyze().getPlan()));
        Assertions.assertThrows(AnalysisException.class,
                () -> f.query("SELECT x FROM " + VIEW_DB + ".v").analyze());
    }

    @Test
    public void storedSqlKeepsItsResultType() {
        Fixture f = new Fixture("SELECT 'text' AS x FROM (SELECT * FROM t) s", "declared_name");
        Plan plan = f.query("SELECT declared_name FROM " + VIEW_DB + ".v").analyze().getPlan();
        Assertions.assertTrue(plan.getOutput().get(0).getDataType().isStringLikeType());
    }

    @Test
    public void viewPoliciesBindToDistinctDeclaredColumns() throws Exception {
        Fixture fixture = new Fixture(
                "SELECT x, x FROM (SELECT CAST(10 AS INT) AS x) t", "a", "b");
        try (ViewReader user = new ViewReader()) {
            AccessControllerManager access = user.access;
            UserIdentity reader = connectContext.getCurrentUserIdentity();
            Mockito.when(access.evalDataMaskPolicies(reader, "internal", VIEW_DB, "v", ImmutableSet.of("a", "b", "x")))
                    .thenReturn(Collections.singletonMap("a", new DataMaskSpec("mask-a", "a + 1")));
            Mockito.when(access.evalRowFilterPolicies(reader, "internal", VIEW_DB, "v"))
                    .thenReturn(Collections.singletonList(RowFilterSpec.restrictive("filter-b", "b > 0")));

            Plan plan = fixture.query("SELECT a, b FROM " + VIEW_DB + ".v").analyze().getPlan();
            List<LogicalProject<?>> masks = plan.collectToList(node -> node instanceof LogicalProject
                    && node.child(0) instanceof LogicalFilter);
            Assertions.assertEquals(1, masks.size(), plan::treeString);
            LogicalProject<?> mask = masks.get(0);
            LogicalFilter<?> filter = (LogicalFilter<?>) mask.child();
            LogicalSubQueryAlias<?> alias = Assertions.assertInstanceOf(LogicalSubQueryAlias.class, filter.child());
            LogicalView<?> view = Assertions.assertInstanceOf(LogicalView.class, alias.child());
            Assertions.assertFalse(((ExternalView) view.getView()).usesInvokerPrivileges());
            List<Slot> slots = view.getOutput();
            Assertions.assertEquals(Arrays.asList("a", "b"), names(view));
            Assertions.assertNotEquals(slots.get(0).getExprId(), slots.get(1).getExprId());
            Assertions.assertEquals(Collections.singleton(slots.get(1)), filter.getPredicate().getInputSlots());
            Assertions.assertEquals(Collections.singleton(slots.get(0)), mask.getProjects().get(0).getInputSlots());
            Assertions.assertNotEquals(slots.get(0).getExprId(), mask.getOutput().get(0).getExprId());
            Assertions.assertEquals(slots.get(1).getExprId(), mask.getOutput().get(1).getExprId());

            Mockito.when(access.evalDataMaskPolicies(reader, "internal", VIEW_DB, "v", ImmutableSet.of("a", "b", "x")))
                    .thenReturn(Collections.singletonMap("x", new DataMaskSpec("mask-x", "x + 1")));
            AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                    () -> fixture.query("SELECT * FROM " + VIEW_DB + ".v").analyze());
            Assertions.assertTrue(error.getMessage().contains("mask on renamed view column 'x'"));
        }
    }

    @Test
    public void caseOnlyRenameKeepsTheExistingColumnGrantKey() throws Exception {
        Fixture fixture = new Fixture("SELECT x AS metric FROM t", "Metric");
        try (ViewReader user = new ViewReader()) {
            AccessControllerManager access = user.access;
            PlanChecker checker = fixture.query("SELECT Metric FROM " + VIEW_DB + ".v").analyze();
            new CheckPrivileges().rewriteRoot(checker.getPlan(), checker.getCascadesContext().getCurrentJobContext());
            Mockito.verify(access).checkColumnsPriv(connectContext, "internal", VIEW_DB, "v",
                    ImmutableSet.of("metric"), PrivPredicate.SELECT);
        }
    }

    @Test
    public void rejectsAnExpandedWildcardWithTheWrongColumnCount() {
        Fixture missing = new Fixture("SELECT * FROM t", "x");
        AnalysisException missingError = Assertions.assertThrows(AnalysisException.class,
                () -> missing.query("SELECT x FROM " + VIEW_DB + ".v").analyze());
        Assertions.assertTrue(missingError.getMessage().contains("returns 2 columns, but declares 1"));
    }

    @Test
    public void rejectsMovingAnExistingColumnGrantToAnotherPosition() {
        Fixture reordered = new Fixture("SELECT * FROM t", "y", "x");
        AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                () -> reordered.query("SELECT * FROM " + VIEW_DB + ".v").analyze());
        Assertions.assertTrue(error.getMessage().contains("changes position"));
    }

    @Test
    public void forwardedViewNameCannotMoveToAnotherPosition() throws Exception {
        String star = "SELECT * FROM inner_v";
        assertMovedColumn(forwardingView(star, "c", "a"));
        assertMovedColumn(forwardingView("SELECT /*+ ORDERED */ * FROM inner_v", "c", "a"));
        assertMovedColumn(forwardingView("SELECT * FROM inner_v /*+ PREAGGOPEN */", "c", "a"));
        Assertions.assertEquals(List.of("a", "e"), names(forwardingView(star, "a", "e").analyze().getPlan()));
        for (String sql : List.of("SELECT c, d FROM inner_v", "SELECT * FROM (SELECT c, d FROM inner_v) s")) {
            Assertions.assertEquals(List.of("c", "a"), names(forwardingView(sql, "c", "a").analyze().getPlan()));
        }
        try (ViewReader user = new ViewReader()) {
            UserIdentity reader = connectContext.getCurrentUserIdentity();
            Mockito.when(user.access.evalDataMaskPolicies(reader, "internal", VIEW_DB, "inner_v",
                    ImmutableSet.of("a", "b", "c", "d")))
                    .thenReturn(Collections.singletonMap("c", new DataMaskSpec("mask-c", "c + 1")));
            assertMovedColumn(forwardingView("SELECT i.* FROM inner_v i WHERE d > 0", "c", "a"));
            Mockito.verify(user.access).evalDataMaskPolicies(reader, "internal", VIEW_DB, "inner_v",
                    ImmutableSet.of("a", "b", "c", "d"));
        }
    }

    @Test
    public void wildcardIgnoresViewNamesInWhereSubquery() {
        PlanChecker outer = forwardingView("SELECT * FROM t WHERE EXISTS (SELECT 1 FROM inner_v)", "x", "a");
        Assertions.assertEquals(List.of("x", "a"), names(outer.analyze().getPlan()));
    }

    @Test
    public void forwardedRepeatedLabelKeepsItsOriginalPosition() {
        PlanChecker outer = new Fixture("SELECT * FROM inner_v", "a", "e").query("SELECT * FROM " + VIEW_DB + ".v");
        outer.getCascadesContext().getStatementContext().getTables()
                .put(List.of("internal", VIEW_DB, "inner_v"), view(10004L, "inner_v",
                        definition("SELECT x AS a, x AS a FROM t", "c", "d")));
        Assertions.assertEquals(List.of("a", "e"), names(outer.analyze().getPlan()));
    }

    private static void assertMovedColumn(PlanChecker checker) {
        AnalysisException error = Assertions.assertThrows(AnalysisException.class, checker::analyze);
        Assertions.assertTrue(error.getMessage().contains("'a' changes position"), error::getMessage);
    }

    private PlanChecker forwardingView(String sql, String... names) {
        PlanChecker outer = new Fixture(sql, names).query("SELECT * FROM " + VIEW_DB + ".v");
        outer.getCascadesContext().getStatementContext().getTables()
                .put(List.of("internal", VIEW_DB, "inner_v"), view(10004L, "inner_v",
                        definition("SELECT x AS a, y AS b FROM t", "c", "d")));
        return outer;
    }

    @Test
    public void projectionOnlyDropsUnboundedViewSort() {
        Fixture sorted = new Fixture("SELECT x FROM t ORDER BY x", "a");
        Plan plan = sorted.query("SELECT a FROM " + VIEW_DB + ".v").analyze().getPlan();
        Assertions.assertFalse(plan.anyMatch(LogicalSort.class::isInstance), plan::treeString);
        Fixture limited = new Fixture("SELECT x FROM t ORDER BY x LIMIT 1", "a");
        Plan top = limited.query("SELECT a FROM " + VIEW_DB + ".v").analyze().getPlan();
        Assertions.assertTrue(top.anyMatch(LogicalSort.class::isInstance), top::treeString);
    }

    @Test
    public void rejectsDuplicateDeclaredColumnsIgnoringCase() {
        Fixture duplicate = new Fixture("SELECT x, y FROM t", "A", "a");
        AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                () -> duplicate.query("SELECT * FROM " + VIEW_DB + ".v").analyze());
        Assertions.assertTrue(error.getMessage().contains("Duplicate view column"), error::getMessage);
    }

    @Test
    public void explicitCteNamesKeepColumnPrivilegesAndRowFilters() throws Exception {
        Fixture outer = new Fixture(
                "WITH src(a, c) AS (SELECT * FROM inner_v) SELECT * FROM src", "a", "b");
        PlanChecker nested = outer.query("SELECT b FROM " + VIEW_DB + ".v");
        nested.getCascadesContext().getStatementContext().getTables()
                .put(List.of("internal", VIEW_DB, "inner_v"), view(10004L, "inner_v",
                        definition("SELECT x AS b, y AS c FROM t", "a", "c")));
        try (ViewReader user = new ViewReader()) {
            AccessControllerManager access = user.access;
            Mockito.when(access.evalRowFilterPolicies(connectContext.getCurrentUserIdentity(), "internal", VIEW_DB, "v"))
                    .thenReturn(List.of(RowFilterSpec.restrictive("filter-a", "a > 0")));
            Plan plan = nested.analyze().getPlan();
            Assertions.assertEquals(List.of("b"), names(plan));
            Assertions.assertTrue(plan.anyMatch(LogicalFilter.class::isInstance));
            new CheckPrivileges().rewriteRoot(plan, nested.getCascadesContext().getCurrentJobContext());
            Mockito.verify(access).checkColumnsPriv(Mockito.eq(connectContext), Mockito.eq("internal"),
                    Mockito.eq(VIEW_DB), Mockito.eq("v"), Mockito.argThat(cols -> cols.contains("b")),
                    Mockito.eq(PrivPredicate.SELECT));
            Mockito.verify(access, Mockito.never()).checkTblPriv(connectContext, "internal", VIEW_DB, "v",
                    PrivPredicate.SELECT);
        }
    }

    @Test
    public void declaredNamesApplyToWildcardAndGroupedOutputs() {
        Fixture wildcard = new Fixture("SELECT * FROM t", "a", "b");
        Assertions.assertEquals(List.of("a", "b"),
                names(wildcard.query("SELECT * FROM " + VIEW_DB + ".v").analyze().getPlan()));
        Fixture grouped = new Fixture("SELECT DISTINCT x AS body_x FROM t GROUP BY x", "a");
        Assertions.assertEquals(List.of("a"),
                names(grouped.query("SELECT * FROM " + VIEW_DB + ".v").analyze().getPlan()));
    }

    private static List<String> names(Plan plan) {
        return plan.getOutput().stream().map(Slot::getName).toList();
    }

    private static ConnectorViewDefinition definition(String sql, String... names) {
        List<ConnectorColumn> columns = Arrays.stream(names).map(name -> new ConnectorColumn(
                name, ConnectorType.of("INT"), "", true, null, true)).toList();
        return new ConnectorViewDefinition(sql, "spark", columns);
    }

    private static PluginDrivenMvccExternalTable view(long id, String name, ConnectorViewDefinition definition) {
        PluginDrivenExternalCatalog catalog = Mockito.mock(PluginDrivenExternalCatalog.class);
        Mockito.when(catalog.getId()).thenReturn(10001L);
        Mockito.when(catalog.getName()).thenReturn("internal");
        PluginDrivenExternalDatabase database = new PluginDrivenExternalDatabase(catalog, 10002L, VIEW_DB, VIEW_DB);
        PluginDrivenMvccExternalTable table = Mockito.spy(
                new PluginDrivenMvccExternalTable(id, name, name, catalog, database));
        Mockito.doNothing().when(table).makeSureInitialized();
        Mockito.doReturn(true).when(table).isView();
        Mockito.doReturn(false).when(table).usesViewMetadata();
        Mockito.doReturn(ConnectorViewMetadata.unversioned(ConnectorViewMetadata.Kind.LEGACY,
                VIEW_DB, name, definition)).when(table).getViewMetadata(true);
        Mockito.doThrow(new AssertionError("Binding must use the captured view schema"))
                .when(table).getFullSchema();
        return table;
    }

    private class ViewReader implements AutoCloseable {
        private final Env original = connectContext.getEnv();
        private final UserIdentity originalUser = connectContext.getCurrentUserIdentity();
        private final AccessControllerManager access = Mockito.mock(AccessControllerManager.class);

        ViewReader() throws Exception {
            Env env = Mockito.spy(original);
            Mockito.doReturn(access).when(env).getAccessManager();
            useUser("view_reader");
            connectContext.setEnv(env);
        }

        @Override
        public void close() {
            connectContext.setEnv(original);
            connectContext.setCurrentUserIdentity(originalUser);
        }
    }

    private class Fixture {
        final PluginDrivenMvccExternalTable table;

        Fixture(String sql, String... names) {
            table = view(10003L, "v", definition(sql, names));
        }

        PlanChecker query(String sql) {
            PlanChecker checker = PlanChecker.from(connectContext).parse(sql);
            checker.getCascadesContext().getStatementContext().getTables()
                    .put(ImmutableList.of("internal", VIEW_DB, "v"), table);
            return checker;
        }
    }
}
