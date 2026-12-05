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
import org.apache.doris.connector.spi.Connector;
import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.ConnectorMetadata;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorStatementScope;
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.ConnectorViewDefinition;
import org.apache.doris.datasource.mvcc.PluginDrivenMvccExternalTable;
import org.apache.doris.mysql.privilege.AccessControllerManager;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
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
import java.util.stream.Collectors;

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
        Fixture f = new Fixture(definition("SELECT x FROM t", "declared_name"));
        Assertions.assertEquals(Collections.singletonList("declared_name"),
                names(f.query("SELECT declared_name FROM " + VIEW_DB + ".v").analyze().getPlan()));
        Assertions.assertThrows(AnalysisException.class,
                () -> f.query("SELECT x FROM " + VIEW_DB + ".v").analyze());
    }

    @Test
    public void viewPoliciesBindToDistinctDeclaredColumns() throws Exception {
        Fixture fixture = new Fixture(definition(
                "SELECT x, x FROM (SELECT CAST(10 AS INT) AS x) t", "a", "b"));
        Env originalEnv = connectContext.getEnv();
        UserIdentity originalUser = connectContext.getCurrentUserIdentity();
        Env env = Mockito.spy(originalEnv);
        AccessControllerManager access = Mockito.mock(AccessControllerManager.class);
        Mockito.doReturn(access).when(env).getAccessManager();
        try {
            connectContext.setEnv(env);
            useUser("view_reader");
            UserIdentity reader = connectContext.getCurrentUserIdentity();
            Mockito.when(access.evalDataMaskPolicies(reader, "internal", VIEW_DB, "v", ImmutableSet.of("a", "b")))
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
            List<Slot> slots = view.getOutput();
            Assertions.assertEquals(Arrays.asList("a", "b"), names(view));
            Assertions.assertNotEquals(slots.get(0).getExprId(), slots.get(1).getExprId());
            Assertions.assertEquals(Collections.singleton(slots.get(1)), filter.getPredicate().getInputSlots());
            Assertions.assertEquals(Collections.singleton(slots.get(0)), mask.getProjects().get(0).getInputSlots());
            Assertions.assertNotEquals(slots.get(0).getExprId(), mask.getOutput().get(0).getExprId());
            Assertions.assertEquals(slots.get(1).getExprId(), mask.getOutput().get(1).getExprId());
        } finally {
            connectContext.setEnv(originalEnv);
            connectContext.setCurrentUserIdentity(originalUser);
        }
    }

    @Test
    public void rejectsAnExpandedWildcardWithIncompatibleColumns() {
        Fixture missing = new Fixture(definition("SELECT * FROM t", "x"));
        AnalysisException missingError = Assertions.assertThrows(AnalysisException.class,
                () -> missing.query("SELECT x FROM " + VIEW_DB + ".v").analyze());
        Assertions.assertTrue(missingError.getMessage().contains("declares 1 columns but its query returns 2"));

        Fixture reordered = new Fixture(definition("SELECT * FROM t", "y", "x"));
        AnalysisException reorderError = Assertions.assertThrows(AnalysisException.class,
                () -> reordered.query("SELECT x FROM " + VIEW_DB + ".v").analyze());
        Assertions.assertTrue(reorderError.getMessage().contains("wildcard output that does not match"));
    }

    private static List<String> names(Plan plan) {
        return plan.getOutput().stream().map(Slot::getName).collect(Collectors.toList());
    }

    private static List<ConnectorColumn> columns(String... names) {
        return Arrays.stream(names).map(name -> new ConnectorColumn(
                name, ConnectorType.of("INT"), "", true, null, true)).collect(Collectors.toList());
    }

    private static ConnectorViewDefinition definition(String sql, String... names) {
        return new ConnectorViewDefinition(sql, "spark", columns(names));
    }

    private class Fixture {
        final PluginDrivenMvccExternalTable table;

        Fixture(ConnectorViewDefinition definition) {
            ConnectorSession session = Mockito.mock(ConnectorSession.class);
            Mockito.when(session.getStatementScope()).thenReturn(ConnectorStatementScope.NONE);
            Connector connector = Mockito.mock(Connector.class);
            ConnectorMetadata metadata = Mockito.mock(ConnectorMetadata.class);
            Mockito.when(connector.getMetadata(Mockito.any())).thenReturn(metadata);
            Mockito.when(metadata.fromRemoteColumnName(
                    Mockito.any(), Mockito.any(), Mockito.any(), Mockito.anyString()))
                    .thenAnswer(invocation -> invocation.getArgument(3));
            PluginDrivenExternalCatalog catalog = Mockito.mock(PluginDrivenExternalCatalog.class);
            Mockito.when(catalog.getId()).thenReturn(10001L);
            Mockito.when(catalog.getName()).thenReturn("internal");
            Mockito.when(catalog.getConnector()).thenReturn(connector);
            Mockito.when(catalog.buildConnectorSession()).thenReturn(session);
            PluginDrivenExternalDatabase database = new PluginDrivenExternalDatabase(catalog, 10002L, VIEW_DB, VIEW_DB);
            table = Mockito.spy(new PluginDrivenMvccExternalTable(10003L, "v", "v", catalog, database));
            Mockito.doNothing().when(table).makeSureInitialized();
            Mockito.doReturn(true).when(table).isView();
            Mockito.doReturn(definition).when(table).getViewDefinition();
            Mockito.doThrow(new AssertionError("Binding must use the captured view schema"))
                    .when(table).getFullSchema();
        }

        PlanChecker query(String sql) {
            PlanChecker checker = PlanChecker.from(connectContext).parse(sql);
            checker.getCascadesContext().getStatementContext().getTables()
                    .put(ImmutableList.of("internal", VIEW_DB, "v"), table);
            return checker;
        }

    }
}
