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
import org.apache.doris.nereids.load.NereidsLoadTaskInfo.NereidsImportColumnDescs;
import org.apache.doris.nereids.load.NereidsStreamLoadTask;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.trees.plans.commands.load.MysqlDataDescription;
import org.apache.doris.nereids.trees.plans.commands.load.MysqlLoadCommand;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.resource.BackendSelectionManager;
import org.apache.doris.resource.spi.BackendSelectionProvider;
import org.apache.doris.system.Backend;
import org.apache.doris.system.SystemInfoService;
import org.apache.doris.thrift.TFileFormatType;
import org.apache.doris.thrift.TFileType;
import org.apache.doris.thrift.TStreamLoadPutRequest;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.lang.reflect.Method;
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
    public void testLoadDataReservedColumn() throws Exception {
        NereidsImportColumnDescs columns = streamLoadColumns("(id, `execute`, name)");
        Assertions.assertEquals(List.of("id", "execute", "name"), columns.getFileColNames());
    }

    @Test
    public void testLoadDataEscapedColumnWithMapping() throws Exception {
        NereidsImportColumnDescs columns = streamLoadColumns("(id, `a``b`, __DORIS_DELETE_SIGN__) SET (v = id + 1)");
        Assertions.assertEquals(List.of("id", "a`b", "__DORIS_DELETE_SIGN__"), columns.getFileColNames());
        Assertions.assertEquals(4, columns.descs.size());
        Assertions.assertEquals("v", columns.descs.get(3).getColumnName());
        Assertions.assertEquals("(id + 1)", columns.descs.get(3).getExpr().toSql());
    }

    private NereidsImportColumnDescs streamLoadColumns(String clause) throws Exception {
        MysqlLoadCommand command = (MysqlLoadCommand) new NereidsParser().parseSingle(
                "LOAD DATA LOCAL INFILE 'test.csv' INTO TABLE t COLUMNS TERMINATED BY ',' " + clause);
        Method method = MysqlLoadManager.class.getDeclaredMethod("getColumns", MysqlDataDescription.class);
        method.setAccessible(true);
        String columns = (String) method.invoke(new MysqlLoadManager(), command.getMysqlDataDescription());

        TStreamLoadPutRequest request = new TStreamLoadPutRequest();
        request.setFileType(TFileType.FILE_STREAM);
        request.setFormatType(TFileFormatType.FORMAT_CSV_PLAIN);
        request.setColumns(columns);
        return NereidsStreamLoadTask.fromTStreamLoadPutRequest(request).getColumnExprDescs();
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

    private String invokeSelectBackendForMySqlLoad(MysqlLoadManager manager, ConnectContext context,
            String database, String table)
            throws Exception {
        Method method = MysqlLoadManager.class.getDeclaredMethod("selectBackendForMySqlLoad",
                ConnectContext.class, String.class, String.class);
        method.setAccessible(true);
        return (String) method.invoke(manager, context, database, table);
    }
}
