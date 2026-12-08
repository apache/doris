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

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.Type;
import org.apache.doris.connector.spi.ConnectorViewDefinition;
import org.apache.doris.datasource.mvcc.PluginDrivenMvccExternalTable;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalFileScan;
import org.apache.doris.nereids.util.PlanChecker;
import org.apache.doris.utframe.TestWithFeService;

import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.Collections;
import java.util.List;
import java.util.Map;

public class PluginDrivenExternalViewNamespaceTest extends TestWithFeService {
    private static final String CATALOG = "internal";
    private static final String STORE = "view_store";
    private static final String SOURCE = "mapped_source";
    private static final String REMOTE_SOURCE = "physical_source";
    private static final List<Column> SCHEMA = ImmutableList.of(new Column("x", Type.INT));

    @Override
    protected void runBeforeAll() throws Exception {
        createDatabase(STORE);
        createDatabase(REMOTE_SOURCE);
        createFunction("CREATE ALIAS FUNCTION " + STORE + ".view_namespace_fn(INT) WITH PARAMETER(n) AS ABS(n)");
    }

    @Test
    public void savedRelationDatabaseDoesNotChangeFunctionLookup() {
        plan(new ConnectorViewDefinition("SELECT view_namespace_fn(CAST(-1 AS INT)) AS x", "doris",
                Collections.emptyList(), REMOTE_SOURCE), REMOTE_SOURCE).analyze();
    }

    @Test
    public void bareNamesUseTheSavedDatabaseInNestedAnalysis() {
        for (String body : ImmutableList.of("SELECT x FROM t",
                "WITH c AS (SELECT x FROM t) SELECT x FROM c", "SELECT x FROM (SELECT x FROM t) s")) {
            Plan plan = plan(new ConnectorViewDefinition(body, "spark", Collections.emptyList(),
                    REMOTE_SOURCE), REMOTE_SOURCE).analyze().getPlan();
            Assertions.assertEquals(REMOTE_SOURCE, remoteDatabase(plan));
        }
    }

    @Test
    public void absentDatabaseUsesTheOwningDatabase() {
        Plan plan = plan(new ConnectorViewDefinition("SELECT x FROM t", "hive", Collections.emptyList()),
                REMOTE_SOURCE).analyze().getPlan();
        Assertions.assertEquals(STORE, remoteDatabase(plan));
    }

    @Test
    public void cachedTableMustBelongToTheExactSavedDatabase() {
        AnalysisException e = Assertions.assertThrows(AnalysisException.class,
                () -> plan(new ConnectorViewDefinition("SELECT x FROM t", "spark", Collections.emptyList(),
                        REMOTE_SOURCE), "other_physical_db").analyze());
        Assertions.assertTrue(e.getMessage().contains("physical database '" + REMOTE_SOURCE + "'"));
    }

    @Test
    public void onlyReferencesUsingTheDefaultRequireItsAvailability() {
        AnalysisException e = Assertions.assertThrows(AnalysisException.class,
                () -> plan(new ConnectorViewDefinition("SELECT x FROM t", "spark", Collections.emptyList(),
                        ""), REMOTE_SOURCE).analyze());
        Assertions.assertTrue(e.getMessage().contains("does not resolve to a default database"));
        plan(new ConnectorViewDefinition("SELECT x FROM " + CATALOG + "." + SOURCE + ".t", "spark",
                Collections.emptyList(), ""), REMOTE_SOURCE).analyze();
        plan(new ConnectorViewDefinition("WITH c AS (SELECT 1 AS x) SELECT x FROM c", "spark",
                Collections.emptyList(), ""), REMOTE_SOURCE).analyze();
    }

    private PlanChecker plan(ConnectorViewDefinition definition, String actualRemoteSource) {
        PluginDrivenExternalCatalog catalog = Mockito.mock(PluginDrivenExternalCatalog.class);
        Mockito.when(catalog.getName()).thenReturn(CATALOG);
        Mockito.when(catalog.localDatabaseNameForView(REMOTE_SOURCE)).thenReturn(SOURCE);
        PluginDrivenExternalDatabase store = new PluginDrivenExternalDatabase(catalog, 10001L, STORE, STORE);
        PluginDrivenExternalDatabase source = new PluginDrivenExternalDatabase(catalog, 10002L, SOURCE, actualRemoteSource);
        PluginDrivenMvccExternalTable view = relation(10003L, "v", catalog, store);
        Mockito.doReturn(true).when(view).isView();
        Mockito.doReturn(definition).when(view).getViewDefinition();
        PlanChecker checker = PlanChecker.from(connectContext).parse("SELECT x FROM " + CATALOG + "." + STORE + ".v");
        Map<List<String>, TableIf> tables = checker.getCascadesContext().getStatementContext().getTables();
        tables.put(ImmutableList.of(CATALOG, STORE, "v"), view);
        tables.put(ImmutableList.of(CATALOG, STORE, "t"), relation(10004L, "t", catalog, store));
        tables.put(ImmutableList.of(CATALOG, SOURCE, "t"), relation(10005L, "t", catalog, source));
        return checker;
    }

    private static PluginDrivenMvccExternalTable relation(long id, String name,
            PluginDrivenExternalCatalog catalog, PluginDrivenExternalDatabase database) {
        PluginDrivenMvccExternalTable table = Mockito.spy(new PluginDrivenMvccExternalTable(
                id, name, name, catalog, database));
        Mockito.doNothing().when(table).makeSureInitialized();
        Mockito.doReturn(false).when(table).isView();
        Mockito.doReturn(LogicalFileScan.SelectedPartitions.NOT_PRUNED)
                .when(table).initSelectedPartitions(Mockito.any());
        Mockito.doReturn(SCHEMA).when(table).getFullSchema();
        Mockito.doReturn(SCHEMA).when(table).getFullSchema(Mockito.any());
        Mockito.doReturn(SCHEMA).when(table).getBaseSchema();
        return table;
    }

    private static String remoteDatabase(Plan plan) {
        LogicalFileScan scan = (LogicalFileScan) plan.collectToList(
                node -> node instanceof LogicalFileScan).get(0);
        return ((PluginDrivenExternalDatabase) scan.getTable().getDatabase()).getRemoteName();
    }
}
