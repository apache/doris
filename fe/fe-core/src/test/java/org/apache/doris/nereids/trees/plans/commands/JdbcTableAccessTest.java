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

import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.JdbcResource;
import org.apache.doris.catalog.JdbcTable;
import org.apache.doris.catalog.Resource;
import org.apache.doris.catalog.ResourceMgr;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.util.PrintableMap;
import org.apache.doris.datasource.CatalogMgr;
import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.datasource.systable.SysTableResolver;
import org.apache.doris.info.TableNameInfo;
import org.apache.doris.mysql.MysqlCommand;
import org.apache.doris.mysql.privilege.AccessControllerManager;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.OriginStatement;
import org.apache.doris.qe.QueryState;
import org.apache.doris.qe.ShowResultSet;
import org.apache.doris.qe.StmtExecutor;

import com.google.common.collect.ImmutableMap;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;

class JdbcTableAccessTest {
    @Test
    void creationRequiresResourceUsageBeforeLookup() throws Exception {
        ConnectContext context = Mockito.mock(ConnectContext.class);
        Env env = Mockito.mock(Env.class);
        AccessControllerManager access = Mockito.mock(AccessControllerManager.class);
        ResourceMgr resources = Mockito.mock(ResourceMgr.class);
        Mockito.when(env.getAccessManager()).thenReturn(access);
        Mockito.when(env.getResourceMgr()).thenReturn(resources);
        Map<String, String> properties = ImmutableMap.of(
                "table", "items", "resource", "inventory", "table_type", "mysql");
        try (MockedStatic<Env> environments = Mockito.mockStatic(Env.class);
                MockedStatic<ConnectContext> contexts = Mockito.mockStatic(ConnectContext.class)) {
            environments.when(Env::getCurrentEnv).thenReturn(env);
            contexts.when(ConnectContext::get).thenReturn(context);
            DdlException error = Assertions.assertThrows(DdlException.class,
                    () -> new JdbcTable(1, "items", Collections.emptyList(), properties));
            Assertions.assertTrue(error.getMessage().contains("USAGE denied"));
            Mockito.verifyNoInteractions(resources);

            Mockito.when(access.checkResourcePriv(context, "inventory", PrivPredicate.USAGE)).thenReturn(true);
            JdbcResource resource = Mockito.mock(JdbcResource.class);
            Mockito.when(resources.getResource("inventory")).thenReturn(resource);
            Mockito.when(resource.getType()).thenReturn(Resource.ResourceType.JDBC);
            Mockito.when(resource.getProperty(Mockito.anyString())).thenReturn("1");
            Mockito.when(resource.getProperty(JdbcResource.JDBC_URL)).thenReturn("jdbc:mysql://example.org/shop");
            JdbcTable table = new JdbcTable(1, "items", Collections.emptyList(), properties);
            Assertions.assertEquals("inventory", table.getResourceName());
        }
    }

    private JdbcTable mockJdbcTable(Env env, ConnectContext context) throws Exception {
        JdbcTable table = Mockito.mock(JdbcTable.class);
        Mockito.when(table.getJdbcUrl()).thenReturn("jdbc:mysql://example.org/shop");
        Mockito.when(table.getDriverUrl()).thenReturn("https://example.org/driver.jar?token=sample");
        Mockito.when(table.getResourceName()).thenReturn("inventory");
        Mockito.when(table.getType()).thenReturn(TableIf.TableType.JDBC);
        AccessControllerManager access = Mockito.mock(AccessControllerManager.class);
        CatalogMgr catalogs = Mockito.mock(CatalogMgr.class);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        Database database = Mockito.mock(Database.class);
        Mockito.when(env.getAccessManager()).thenReturn(access);
        Mockito.when(env.getCatalogMgr()).thenReturn(catalogs);
        String ctl = InternalCatalog.INTERNAL_CATALOG_NAME;
        Mockito.when(catalogs.getCatalogOrAnalysisException(ctl)).thenReturn(catalog);
        Mockito.when(catalog.getDbOrAnalysisException("shop")).thenReturn(database);
        Mockito.when(database.getTableNullable("items")).thenReturn(table);
        Mockito.when(database.getTableOrDdlException("items")).thenReturn(table);
        Mockito.when(access.checkTblPriv(context, ctl, "shop", "items", PrivPredicate.SHOW)).thenReturn(true);
        return table;
    }

    @Test
    void describeMasksConnectionDetailsWithoutReadingPassword() throws Exception {
        ConnectContext context = Mockito.mock(ConnectContext.class);
        Env env = Mockito.mock(Env.class);
        JdbcTable table = mockJdbcTable(env, context);
        ShowResultSet result;
        try (MockedStatic<Env> environments = Mockito.mockStatic(Env.class);
                MockedStatic<ConnectContext> contexts = Mockito.mockStatic(ConnectContext.class)) {
            environments.when(Env::getCurrentEnv).thenReturn(env);
            contexts.when(ConnectContext::get).thenReturn(context);
            DescribeCommand command = new DescribeCommand(new TableNameInfo("shop", "items"), true, null);
            result = command.doRun(context, null);
        }
        List<String> row = result.getResultRows().get(0);
        Assertions.assertEquals(8, result.getMetaData().getColumnCount());
        Assertions.assertEquals("Resource", result.getMetaData().getColumn(6).getName());
        Assertions.assertEquals(8, row.size());
        Assertions.assertEquals(PrintableMap.PASSWORD_MASK, row.get(0));
        Assertions.assertEquals(PrintableMap.PASSWORD_MASK, row.get(2));
        Assertions.assertFalse(row.get(4).contains("sample"));
        Assertions.assertEquals("inventory", row.get(6));
        Mockito.verify(table, Mockito.never()).getJdbcPasswd();
    }

    @Test
    void preparedDescribeUsesJdbcColumnsBeforeExecution() throws Exception {
        ConnectContext context = Mockito.mock(ConnectContext.class);
        Env env = Mockito.mock(Env.class);
        JdbcTable table = mockJdbcTable(env, context);
        Mockito.when(context.getCommand()).thenReturn(MysqlCommand.COM_STMT_PREPARE);
        Mockito.when(context.getStatementContext()).thenReturn(new StatementContext());
        Mockito.when(context.getDatabase()).thenReturn("shop");
        StmtExecutor executor = Mockito.mock(StmtExecutor.class);
        List<Slot> fields = new ArrayList<>();
        Mockito.doAnswer(invocation -> {
            fields.addAll(invocation.<List<Slot>>getArgument(2));
            return null;
        }).when(executor).sendStmtPrepareOK(Mockito.eq(1), Mockito.anyList(), Mockito.anyList());

        try (MockedStatic<Env> environments = Mockito.mockStatic(Env.class);
                MockedStatic<ConnectContext> contexts = Mockito.mockStatic(ConnectContext.class)) {
            environments.when(Env::getCurrentEnv).thenReturn(env);
            contexts.when(ConnectContext::get).thenReturn(context);
            DescribeCommand command = new DescribeCommand(new TableNameInfo("items"), true, null);
            PrepareCommand prepare = new PrepareCommand("1", command, Collections.emptyList(),
                    new OriginStatement("DESC items ALL", 0));
            prepare.run(context, executor);
            Mockito.verify(table, Mockito.never()).getJdbcUrl();

            List<String> names = Arrays.asList("JdbcUrl", "User", "Password", "DriverClass", "DriverUrl",
                    "Table", "Resource", "TableType");
            Assertions.assertEquals(names.size(), fields.size());
            Mockito.when(context.getCommand()).thenReturn(MysqlCommand.COM_STMT_EXECUTE);
            ShowResultSet result = command.doRun(context, executor);
            Mockito.verify(env.getAccessManager(), Mockito.times(2)).checkTblPriv(context,
                    InternalCatalog.INTERNAL_CATALOG_NAME, "shop", "items", PrivPredicate.SHOW);
            Assertions.assertEquals(names.size(), result.getMetaData().getColumnCount());
            for (int i = 0; i < names.size(); i++) {
                Assertions.assertEquals(names.get(i), fields.get(i).getName());
                Assertions.assertEquals(names.get(i), result.getMetaData().getColumn(i).getName());
                Assertions.assertEquals(fields.get(i).getDataType().toCatalogDataType(),
                        result.getMetaData().getColumn(i).getType());
            }
        }
    }

    @Test
    void nativeSystemTableMetadataMatchesExecution() throws Exception {
        Env env = Mockito.mock(Env.class);
        ConnectContext context = Mockito.mock(ConnectContext.class);
        JdbcTable base = mockJdbcTable(env, context);
        Mockito.when(env.getAccessManager().checkTblPriv(context, "lake", "shop", "items", PrivPredicate.SHOW))
                .thenReturn(true);
        ExternalTable system = Mockito.mock(ExternalTable.class);
        Mockito.when(system.getFullSchema()).thenReturn(Collections.emptyList());
        CatalogMgr catalogs = env.getCatalogMgr();
        InternalCatalog catalog = (InternalCatalog) catalogs.getCatalogOrAnalysisException(
                InternalCatalog.INTERNAL_CATALOG_NAME);
        Mockito.when(catalogs.getCatalogOrAnalysisException("lake")).thenReturn(catalog);
        try (MockedStatic<Env> environments = Mockito.mockStatic(Env.class);
                MockedStatic<SysTableResolver> resolver = Mockito.mockStatic(SysTableResolver.class)) {
            environments.when(Env::getCurrentEnv).thenReturn(env);
            resolver.when(() -> SysTableResolver.resolveForDescribe(base, "lake", "shop", "items$files"))
                    .thenReturn(Optional.of(SysTableResolver.SysTableDescribe.forNative(null, system)));
            DescribeCommand command = new DescribeCommand(new TableNameInfo("lake", "shop", "items$files"),
                    true, null);
            Assertions.assertEquals(6, command.getPrepareMetaData(context).getColumnCount());
            Mockito.verify(system, Mockito.never()).getFullSchema();
            Assertions.assertEquals(6, command.doRun(context, null).getMetaData().getColumnCount());
        }
    }

    @Test
    void preparedDescribeChecksShowBeforePublishingMetadata() throws Exception {
        ConnectContext context = Mockito.mock(ConnectContext.class);
        Env env = Mockito.mock(Env.class);
        mockJdbcTable(env, context);
        Mockito.when(context.getState()).thenReturn(new QueryState());
        Mockito.when(env.getAccessManager().checkTblPriv(context, InternalCatalog.INTERNAL_CATALOG_NAME,
                "shop", "items", PrivPredicate.SHOW)).thenReturn(false);
        Mockito.when(context.getCommand()).thenReturn(MysqlCommand.COM_STMT_PREPARE);
        Mockito.when(context.getStatementContext()).thenReturn(new StatementContext());
        StmtExecutor executor = Mockito.mock(StmtExecutor.class);
        try (MockedStatic<Env> environments = Mockito.mockStatic(Env.class);
                MockedStatic<ConnectContext> contexts = Mockito.mockStatic(ConnectContext.class)) {
            environments.when(Env::getCurrentEnv).thenReturn(env);
            contexts.when(ConnectContext::get).thenReturn(context);
            DescribeCommand command = new DescribeCommand(new TableNameInfo("shop", "items"), true, null);
            PrepareCommand prepare = new PrepareCommand("1", command, Collections.emptyList(),
                    new OriginStatement("DESC shop.items ALL", 0));
            Assertions.assertThrows(AnalysisException.class, () -> prepare.run(context, executor));
            Mockito.verify(executor, Mockito.never()).sendStmtPrepareOK(Mockito.anyInt(),
                    Mockito.anyList(), Mockito.anyList());
        }
    }

    @Test
    void repeatedDescribeKeepsPreviousResultsIndependent() throws Exception {
        ConnectContext context = Mockito.mock(ConnectContext.class);
        Env env = Mockito.mock(Env.class);
        JdbcTable table = mockJdbcTable(env, context);
        try (MockedStatic<Env> environments = Mockito.mockStatic(Env.class);
                MockedStatic<ConnectContext> contexts = Mockito.mockStatic(ConnectContext.class)) {
            environments.when(Env::getCurrentEnv).thenReturn(env);
            contexts.when(ConnectContext::get).thenReturn(context);
            DescribeCommand command = new DescribeCommand(new TableNameInfo("shop", "items"), true, null);
            ShowResultSet first = command.doRun(context, null);
            Mockito.when(table.getResourceName()).thenReturn("updated");
            ShowResultSet second = command.doRun(context, null);
            Assertions.assertEquals(1, second.getResultRows().size());
            Assertions.assertEquals("updated", second.getResultRows().get(0).get(6));
            Assertions.assertEquals(1, first.getResultRows().size());
            Assertions.assertEquals("inventory", first.getResultRows().get(0).get(6));
        }
    }
}
