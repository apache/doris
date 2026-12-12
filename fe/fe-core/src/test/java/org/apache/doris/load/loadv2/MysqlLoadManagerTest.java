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

package org.apache.doris.load.loadv2;

import org.apache.doris.catalog.Env;
import org.apache.doris.common.Config;
import org.apache.doris.load.StreamLoadHandler;
import org.apache.doris.nereids.analyzer.UnboundSlot;
import org.apache.doris.nereids.load.NereidsDataDescription;
import org.apache.doris.nereids.load.NereidsLoadUtils;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.plans.commands.load.MysqlDataDescription;
import org.apache.doris.nereids.trees.plans.commands.load.MysqlLoadCommand;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.resource.BackendSelectionManager;
import org.apache.doris.resource.spi.BackendSelectionProvider;
import org.apache.doris.system.Backend;
import org.apache.doris.system.SystemInfoService;

import com.google.common.collect.Lists;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public class MysqlLoadManagerTest {

    @AfterEach
    void resetBackendSelectionProvider() {
        BackendSelectionManager.resetProviderForTest();
    }

    private final String originalCloudUniqueId = Config.cloud_unique_id;

    @AfterEach
    public void tearDown() {
        Config.cloud_unique_id = originalCloudUniqueId;
        ConnectContext.remove();
    }

    @Test
    public void testSelectBackendForCloudMySqlLoadIgnoresLoadSelection() throws Exception {
        Config.cloud_unique_id = "cloud";
        ConnectContext context = new ConnectContext();
        context.setCloudCluster("cg1");
        context.setThreadLocalInfo();
        MysqlLoadManager manager = new MysqlLoadManager();
        Backend backend = Mockito.mock(Backend.class);
        Mockito.when(backend.getHost()).thenReturn("be-host");
        Mockito.when(backend.getHttpPort()).thenReturn(8040);
        BackendSelectionProvider provider = Mockito.mock(BackendSelectionProvider.class);

        BackendSelectionManager.setProviderForTest(provider);
        try (MockedStatic<StreamLoadHandler> mockedStreamLoad = Mockito.mockStatic(StreamLoadHandler.class)) {
            mockedStreamLoad.when(() -> StreamLoadHandler.selectBackend("cg1")).thenReturn(backend);

            String url = invokeSelectBackendForMySqlLoad(manager, context, "db1", "tbl1");

            Assertions.assertEquals("http://be-host:8040/api/db1/tbl1/_stream_load", url);
            mockedStreamLoad.verify(() -> StreamLoadHandler.selectBackend("cg1"));
            Mockito.verifyNoInteractions(provider);
        }
    }

    @Test
    public void testSelectBackendForMySqlLoadUsesExplicitContext() throws Exception {
        Config.cloud_unique_id = "";
        ConnectContext context = new ConnectContext();
        MysqlLoadManager manager = new MysqlLoadManager();
        SystemInfoService systemInfoService = Mockito.mock(SystemInfoService.class);
        Backend backend = Mockito.mock(Backend.class);
        Mockito.when(backend.getHost()).thenReturn("be-host");
        Mockito.when(backend.getHttpPort()).thenReturn(8040);
        Mockito.when(systemInfoService.selectBackendIdsByPolicy(Mockito.any(), Mockito.eq(-1)))
                .thenReturn(Collections.singletonList(1L));
        Mockito.when(systemInfoService.getBackend(1L)).thenReturn(backend);

        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class);
                MockedStatic<BackendSelectionManager> mockedSelection =
                        Mockito.mockStatic(BackendSelectionManager.class)) {
            mockedEnv.when(Env::getCurrentSystemInfo).thenReturn(systemInfoService);
            mockedSelection.when(() -> BackendSelectionManager.chooseLoadBackend(
                    Mockito.same(context), Mockito.anyList())).thenReturn(backend);

            String url = invokeSelectBackendForMySqlLoad(manager, context, "café", "sales/Q1? +%23#");

            Assertions.assertEquals("http://be-host:8040/api/caf%C3%A9/sales%2FQ1%3F%20%2B%2523%23/_stream_load", url);
            mockedSelection.verify(() -> BackendSelectionManager.chooseLoadBackend(
                    Mockito.same(context), Mockito.anyList()));
        }
    }

    // The columns header is reparsed as SQL by stream load, so reserved words and backticks must survive it.
    @Test
    public void testMySqlLoadColumnsHeaderKeepsQuotedColumnNames() throws Exception {
        MysqlDataDescription desc = parseMySqlLoad(
                "(id, `execute`, `we``ird`, __DORIS_DELETE_SIGN__)");

        String columns = invokeGetColumns(desc, MysqlDataDescription.class);

        Assertions.assertEquals(desc.getColumns(), parseStreamLoadColumnNames(columns));
    }

    @Test
    public void testLoadCommandColumnsHeaderKeepsQuotedColumnNames() throws Exception {
        List<String> columnNames = parseMySqlLoad("(id, `execute`, `we``ird`, __DORIS_DELETE_SIGN__)").getColumns();
        NereidsDataDescription desc = new NereidsDataDescription("tbl1", null,
                Lists.newArrayList("/tmp/test.csv"), new ArrayList<>(columnNames), null, "csv", false, null);

        String columns = invokeGetColumns(desc, NereidsDataDescription.class);

        // NereidsDataDescription lowercases csv field names, so compare with the names it holds.
        Assertions.assertEquals(desc.getFileFieldNames(), parseStreamLoadColumnNames(columns));
    }

    @Test
    public void testMySqlLoadColumnsHeaderKeepsColumnMappings() throws Exception {
        MysqlDataDescription desc = parseMySqlLoad("(c1, c2) SET (id = c1, name = upper(c2))");

        String columns = invokeGetColumns(desc, MysqlDataDescription.class);

        List<Expression> parsed = NereidsLoadUtils.parseExpressionSeq(columns);

        Assertions.assertEquals(4, parsed.size());
        Assertions.assertEquals(desc.getColumns(), parseStreamLoadColumnNames(parsed.subList(0, 2)));
        Assertions.assertEquals(desc.getColumnMappingList().get(0).toSql(), parsed.get(2).toSql());
        Assertions.assertEquals(desc.getColumnMappingList().get(1).toSql(), parsed.get(3).toSql());
    }

    private static MysqlDataDescription parseMySqlLoad(String columnsClause) {
        MysqlLoadCommand command = (MysqlLoadCommand) new NereidsParser().parseSingle(
                "LOAD DATA LOCAL INFILE '/tmp/test.csv' INTO TABLE db1.tbl1 COLUMNS TERMINATED BY ',' "
                        + columnsClause);
        return command.getMysqlDataDescription();
    }

    private static String invokeGetColumns(Object desc, Class<?> descClass) throws Exception {
        Method method = MysqlLoadManager.class.getDeclaredMethod("getColumns", descClass);
        method.setAccessible(true);
        return (String) method.invoke(new MysqlLoadManager(), desc);
    }

    // Mirrors NereidsStreamLoadTask.setColumnToColumnExpr, which turns the header back into column names.
    private static List<String> parseStreamLoadColumnNames(String columns) throws Exception {
        return parseStreamLoadColumnNames(NereidsLoadUtils.parseExpressionSeq(columns));
    }

    private static List<String> parseStreamLoadColumnNames(List<Expression> expressions) {
        List<String> names = new ArrayList<>();
        for (Expression expression : expressions) {
            names.add(((UnboundSlot) expression).getName());
        }
        return names;
    }

    private String invokeSelectBackendForMySqlLoad(MysqlLoadManager manager, ConnectContext context,
            String database, String table)
            throws Exception {
        Method method = MysqlLoadManager.class.getDeclaredMethod("selectBackendForMySqlLoad",
                ConnectContext.class, String.class, String.class);
        method.setAccessible(true);
        return (String) method.invoke(manager, context, database, table);
    }
}
