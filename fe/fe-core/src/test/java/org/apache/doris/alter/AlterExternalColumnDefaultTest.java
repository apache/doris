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

package org.apache.doris.alter;

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.TableIf.TableType;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.datasource.ExternalCatalog;
import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.nereids.trees.plans.commands.AlterTableCommand;
import org.apache.doris.nereids.trees.plans.commands.info.AddColumnOp;
import org.apache.doris.nereids.trees.plans.commands.info.AddColumnsOp;
import org.apache.doris.nereids.trees.plans.commands.info.ColumnDefinition;
import org.apache.doris.nereids.trees.plans.commands.info.DefaultValue;
import org.apache.doris.nereids.trees.plans.commands.info.ModifyColumnOp;
import org.apache.doris.nereids.types.IntegerType;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.List;
import java.util.Map;
import java.util.Optional;

class AlterExternalColumnDefaultTest {
    @Test
    void explicitNullIsAttachedToExternalRequestsWithoutChangingTheAnalyzedColumns() throws Exception {
        ColumnDefinition explicit = new ColumnDefinition("marked", IntegerType.INSTANCE, false, null, true,
                Optional.of(DefaultValue.NULL_DEFAULT_VALUE), "comment", true);
        ColumnDefinition plain = new ColumnDefinition("plain", IntegerType.INSTANCE, true);
        Column analyzed = explicit.translateToCatalogStyleForSchemaChange();
        AddColumnOp add = new AddColumnOp(explicit, null, null, Map.of());
        add.setColumn(analyzed);
        ModifyColumnOp modify = new ModifyColumnOp(explicit, null, null, Map.of());
        modify.setColumn(analyzed);
        AddColumnsOp batch = Mockito.spy(new AddColumnsOp(List.of(plain, explicit), null, Map.of()));
        Mockito.doReturn(List.of(plain.translateToCatalogStyle(), analyzed)).when(batch).getColumns();

        ExternalTable table = Mockito.mock(ExternalTable.class);
        ExternalCatalog catalog = Mockito.mock(ExternalCatalog.class);
        Mockito.when(table.getCatalog()).thenReturn(catalog);
        Mockito.when(table.getType()).thenReturn(TableType.PLUGIN_EXTERNAL_TABLE);
        try (MockedStatic<Env> env = Mockito.mockStatic(Env.class)) {
            Env current = Mockito.mock(Env.class, Mockito.RETURNS_DEEP_STUBS);
            env.when(Env::getCurrentEnv).thenReturn(current);
            var database = current.getCatalogMgr().getCatalogOrDdlException("lake").getDbOrDdlException("db");
            Mockito.doReturn(table).when(database).getTableOrDdlException("t");
            Alter alter = Mockito.mock(Alter.class, Mockito.CALLS_REAL_METHODS);
            alter.processAlterTable(new AlterTableCommand(new TableNameInfo("lake", "db", "t"),
                    List.of(add, batch, modify)));
        }

        ArgumentCaptor<Column> request = ArgumentCaptor.forClass(Column.class);
        Mockito.verify(catalog).addColumn(Mockito.same(table), Mockito.eq(add.getColumnPath()),
                request.capture(), Mockito.isNull());
        Mockito.verify(catalog).modifyColumn(Mockito.same(table), Mockito.eq(modify.getColumnPath()),
                request.capture(), Mockito.isNull());
        for (Column column : request.getAllValues()) {
            Assertions.assertNotSame(analyzed, column);
            Assertions.assertEquals("NULL", column.getConnectorDefaultValueSql());
            Assertions.assertEquals("comment", column.getComment());
        }
        Mockito.verify(catalog).addColumns(Mockito.same(table), Mockito.argThat(columns ->
                columns.size() == 2 && "plain".equals(columns.get(0).getName())
                        && columns.get(0).getConnectorDefaultValueSql() == null
                        && columns.get(1) != analyzed && "marked".equals(columns.get(1).getName())
                        && "NULL".equals(columns.get(1).getConnectorDefaultValueSql())));
        Assertions.assertNull(analyzed.getConnectorDefaultValueSql());
        Assertions.assertNull(analyzed.getDefaultValueSql());
    }
}
