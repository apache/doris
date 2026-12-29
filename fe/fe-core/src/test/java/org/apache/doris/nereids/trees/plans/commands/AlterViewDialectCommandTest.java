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

package org.apache.doris.nereids.trees.plans.commands;

import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.View;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.connector.spi.ConnectorCapability;
import org.apache.doris.connector.spi.ConnectorViewDefinition;
import org.apache.doris.connector.spi.ConnectorViewDialectChange.Operation;
import org.apache.doris.connector.spi.ConnectorViewMetadata;
import org.apache.doris.connector.spi.ConnectorViewMetadata.Representation;
import org.apache.doris.datasource.CatalogMgr;
import org.apache.doris.datasource.plugin.PluginDrivenExternalCatalog;
import org.apache.doris.datasource.plugin.PluginDrivenExternalTable;
import org.apache.doris.mysql.privilege.AccessControllerManager;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.StmtExecutor;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.List;
import java.util.Map;

public class AlterViewDialectCommandTest {
    private static final String UNSUPPORTED = "Catalog lake does not support ALTER VIEW ... ADD DIALECT";
    private static final Representation SPARK = new Representation("sql", "spark", "SELECT 7 AS c");

    private static AlterViewDialectCommand parse(String sql) {
        LogicalPlan plan = new NereidsParser().parseSingle(sql);
        Assertions.assertInstanceOf(AlterViewDialectCommand.class, plan, sql);
        return (AlterViewDialectCommand) plan;
    }

    private static AlterViewDialectCommand command(Operation operation) {
        return new AlterViewDialectCommand(new TableNameInfo("lake", "lake_db", "v"), operation, "SELECT 42 AS c");
    }

    private static PluginDrivenExternalCatalog catalog(boolean writesDialects) {
        PluginDrivenExternalCatalog catalog = Mockito.mock(PluginDrivenExternalCatalog.class);
        Mockito.when(catalog.hasConnectorCapability(ConnectorCapability.SUPPORTS_VIEW_DIALECT_WRITE))
                .thenReturn(writesDialects);
        return catalog;
    }

    private static PluginDrivenExternalTable externalTable(boolean view, boolean viewMetadata) {
        PluginDrivenExternalTable table = Mockito.mock(PluginDrivenExternalTable.class);
        Mockito.when(table.isView()).thenReturn(view);
        Mockito.when(table.usesViewMetadata()).thenReturn(viewMetadata);
        return table;
    }

    private static ConnectorViewMetadata versionedView(Representation... representations) {
        return versionedView(false, representations);
    }

    private static ConnectorViewMetadata versionedView(boolean definerRights, Representation... representations) {
        return new ConnectorViewMetadata(ConnectorViewMetadata.Kind.ICEBERG_VIEW, "v", List.of("lake_db"),
                List.of(), List.of(representations), new ConnectorViewMetadata.Version("uuid-1", 1, 0,
                        "revision-1", Map.of()),
                null, List.of("lake_db"), null, Map.of(), List.of("spark"), null, definerRights);
    }

    @Test
    public void addAndModifyDialectParseIntoTheirOwnCommand() {
        AlterViewDialectCommand add = parse("ALTER VIEW lake.sales.customer_summary ADD DIALECT AS\n"
                + "WITH s AS (SELECT 1 AS a) SELECT a FROM s");
        Assertions.assertEquals(Operation.ADD, add.getOperation());
        Assertions.assertEquals(List.of("lake", "sales", "customer_summary"), List.of(add.getViewName().getCtl(),
                add.getViewName().getDb(), add.getViewName().getTbl()));
        // The query is stored as written, not rewritten into names qualified by this Doris instance's catalogs.
        Assertions.assertEquals("WITH s AS (SELECT 1 AS a) SELECT a FROM s", add.getQuerySql());

        AlterViewDialectCommand modify = parse("alter view customer_summary modify dialect as select 1 as a");
        Assertions.assertEquals(Operation.MODIFY, modify.getOperation());
        Assertions.assertEquals("customer_summary", modify.getViewName().getTbl());
        Assertions.assertEquals("select 1 as a", modify.getQuerySql());

        // The forms that change a Doris view keep their command, and DIALECT stays usable as a name.
        NereidsParser parser = new NereidsParser();
        Assertions.assertInstanceOf(AlterViewCommand.class, parser.parseSingle("ALTER VIEW v AS SELECT 1"));
        Assertions.assertInstanceOf(AlterViewCommand.class, parser.parseSingle("ALTER VIEW v MODIFY COMMENT 'c'"));
        Assertions.assertNotNull(parser.parseSingle("SELECT dialect FROM dialect.dialect AS dialect"));
    }

    @Test
    public void viewNameWithMoreThanThreePartsIsRefused() {
        // WHY: a table name keeps the last three parts of a longer name, so prefix.lake.sales.v would change
        // lake.sales.v; the statement is refused while it is parsed, before any catalog is read.
        // MUTATION: drop the check -> the statement parses -> red.
        AnalysisException refused = Assertions.assertThrows(AnalysisException.class, () -> new NereidsParser()
                .parseSingle("ALTER VIEW prefix.lake.sales.v MODIFY DIALECT AS SELECT 1 AS a"));
        Assertions.assertEquals("nameParts in alter view should be [ctl.][db.]tbl", refused.getMessage());
    }

    @Test
    public void callerWithoutAlterIsRefusedBeforeTheViewIsLookedUp() throws Exception {
        // WHY: the ALTER check runs before the catalog, database and view are looked up, as DROP VIEW's does, so a
        // caller without the privilege gets the same refusal whether they exist or not, and cannot probe for objects
        // outside their grants. MUTATION: look the view up first -> the missing catalog's error reaches the caller
        // -> red.
        AccessControllerManager accessManager = Mockito.mock(AccessControllerManager.class);
        Mockito.when(accessManager.checkTblPriv(Mockito.any(ConnectContext.class), Mockito.any(TableNameInfo.class),
                Mockito.eq(PrivPredicate.ALTER))).thenReturn(false);
        CatalogMgr catalogMgr = Mockito.mock(CatalogMgr.class);
        Mockito.when(catalogMgr.getCatalogOrAnalysisException("lake"))
                .thenThrow(new org.apache.doris.common.AnalysisException("Unknown catalog 'lake'"));
        Env env = Mockito.mock(Env.class);
        Mockito.when(env.getAccessManager()).thenReturn(accessManager);
        Mockito.when(env.getCatalogMgr()).thenReturn(catalogMgr);
        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            org.apache.doris.common.AnalysisException denied = Assertions.assertThrows(
                    org.apache.doris.common.AnalysisException.class,
                    () -> command(Operation.ADD).run(new ConnectContext(), Mockito.mock(StmtExecutor.class)));
            Assertions.assertEquals("Access denied; you need (at least one of) the (Admin_priv,Alter_priv) "
                    + "privilege(s) on table v for this operation", denied.getDetailMessage());
        }
        Mockito.verifyNoInteractions(catalogMgr);
    }

    @Test
    public void onlyAViewThatACatalogWritingDialectsReadsThroughItsMetadataIsChanged() {
        // WHY: every other object fails with its own reason before the query is analyzed or anything is written.
        // MUTATION: drop a branch -> the object reaches the connector, which throws, or whose commit may not protect
        // a version another engine committed meanwhile -> red.
        AlterViewDialectCommand add = command(Operation.ADD);
        PluginDrivenExternalCatalog writes = catalog(true);
        AnalysisException dorisView = Assertions.assertThrows(AnalysisException.class,
                () -> add.checkTarget(writes, Mockito.mock(View.class)));
        Assertions.assertEquals("lake.lake_db.v is a Doris view; use ALTER VIEW ... AS to change its query",
                dorisView.getMessage());
        Assertions.assertEquals("lake.lake_db.v is not a view", Assertions.assertThrows(
                AnalysisException.class, () -> add.checkTarget(writes, Mockito.mock(OlapTable.class))).getMessage());
        Assertions.assertEquals("lake.lake_db.v is not a view", Assertions.assertThrows(
                AnalysisException.class, () -> add.checkTarget(writes, externalTable(false, true))).getMessage());

        // A catalog whose connector does not declare the capability; the message names the operation.
        PluginDrivenExternalTable view = externalTable(true, true);
        Assertions.assertEquals(UNSUPPORTED, Assertions.assertThrows(AnalysisException.class,
                () -> add.checkTarget(catalog(false), view)).getMessage());
        Assertions.assertEquals("Catalog lake does not support ALTER VIEW ... MODIFY DIALECT",
                Assertions.assertThrows(AnalysisException.class,
                        () -> command(Operation.MODIFY).checkTarget(catalog(false), view)).getMessage());
        // A view this statement reads without its metadata has no version to validate against.
        Assertions.assertEquals(UNSUPPORTED, Assertions.assertThrows(AnalysisException.class,
                () -> add.checkTarget(writes, externalTable(true, false))).getMessage());

        Assertions.assertSame(view, add.checkTarget(writes, view));
    }

    @Test
    public void whatTheViewStoresDecidesBetweenAddAndModify() {
        AlterViewDialectCommand add = command(Operation.ADD);
        AlterViewDialectCommand modify = command(Operation.MODIFY);
        // A view read as its single stored definition has no version to base a new one on.
        ConnectorViewMetadata unversioned = ConnectorViewMetadata.unversioned(ConnectorViewMetadata.Kind.HIVE_VIEW,
                "lake_db", "v", new ConnectorViewDefinition("SELECT 9 AS c", "hive", List.of()));
        Assertions.assertEquals("View lake.lake_db.v is not versioned, so it cannot store SQL per dialect",
                Assertions.assertThrows(AnalysisException.class, () -> add.checkStoredDialects(unversioned))
                        .getMessage());

        ConnectorViewMetadata withDoris = versionedView(SPARK, new Representation("sql", "DoRiS", "SELECT 42 AS c"));
        Assertions.assertEquals("View lake.lake_db.v already has Doris SQL (dialect 'DoRiS'); use MODIFY DIALECT",
                Assertions.assertThrows(AnalysisException.class, () -> add.checkStoredDialects(withDoris))
                        .getMessage());
        ConnectorViewMetadata sparkOnly = versionedView(SPARK);
        Assertions.assertEquals("View lake.lake_db.v has no Doris SQL; use ADD DIALECT",
                Assertions.assertThrows(AnalysisException.class, () -> modify.checkStoredDialects(sparkOnly))
                        .getMessage());
        // SQL a read cannot use is not written into: the new version would keep the defect.
        ConnectorViewMetadata duplicate = versionedView(SPARK, new Representation("sql", "Spark", "SELECT 8 AS c"));
        Assertions.assertEquals("View v: duplicate SQL dialect Spark", Assertions.assertThrows(
                AnalysisException.class, () -> add.checkStoredDialects(duplicate)).getMessage());

        add.checkStoredDialects(sparkOnly);
        modify.checkStoredDialects(withDoris);
    }

    @Test
    public void viewThatRequiresDefinerRightsIsNotChanged() {
        // WHY: a read refuses a view that requires definer rights, so Doris SQL stored in one would never run, while
        // the statement reported success. MUTATION: drop the check -> both statements pass the checks -> red.
        String refused = "View lake.lake_db.v requires definer rights, which Doris does not support, so it cannot "
                + "read Doris SQL stored in it";
        Assertions.assertEquals(refused, Assertions.assertThrows(AnalysisException.class,
                () -> command(Operation.ADD).checkStoredDialects(versionedView(true, SPARK))).getMessage());
        ConnectorViewMetadata withDoris = versionedView(true, SPARK,
                new Representation("sql", "doris", "SELECT 42 AS c"));
        Assertions.assertEquals(refused, Assertions.assertThrows(AnalysisException.class,
                () -> command(Operation.MODIFY).checkStoredDialects(withDoris)).getMessage());
    }
}
