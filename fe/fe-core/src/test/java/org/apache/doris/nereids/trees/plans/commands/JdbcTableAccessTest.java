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
import org.apache.doris.common.DdlException;
import org.apache.doris.common.util.PrintableMap;
import org.apache.doris.datasource.CatalogMgr;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.info.TableNameInfo;
import org.apache.doris.mysql.privilege.AccessControllerManager;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.ShowResultSet;

import com.google.common.collect.ImmutableMap;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.Collections;
import java.util.List;
import java.util.Map;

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

    @Test
    void describeMasksConnectionDetailsWithoutReadingPassword() throws Exception {
        JdbcTable table = Mockito.mock(JdbcTable.class);
        Mockito.when(table.getJdbcUrl()).thenReturn("jdbc:mysql://example.org/shop");
        Mockito.when(table.getDriverUrl()).thenReturn("https://example.org/driver.jar?token=sample");
        Mockito.when(table.getResourceName()).thenReturn("inventory");
        Mockito.when(table.getType()).thenReturn(TableIf.TableType.JDBC);
        ConnectContext context = Mockito.mock(ConnectContext.class);
        Env env = Mockito.mock(Env.class);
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
}
