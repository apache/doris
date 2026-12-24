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

package org.apache.doris.planner;

import org.apache.doris.analysis.TupleDescriptor;
import org.apache.doris.analysis.TupleId;
import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.DatabaseIf;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.datasource.CatalogIf;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.service.FrontendOptions;
import org.apache.doris.thrift.TPlanNode;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

public class SchemaScanNodeMasterFeTest {
    private static final String MASTER_HOST = "master-fe.example.com";
    private static final int MASTER_RPC_PORT = 9020;

    private ConnectContext previousContext;

    @BeforeEach
    public void setUp() {
        previousContext = ConnectContext.get();
        ConnectContext context = new ConnectContext();
        context.setCurrentUserIdentity(UserIdentity.ROOT);
        context.setThreadLocalInfo();
    }

    @AfterEach
    public void tearDown() {
        ConnectContext.remove();
        if (previousContext != null) {
            previousContext.setThreadLocalInfo();
        }
    }

    @Test
    public void testRoutineLoadJobsScanFromMasterFe() throws Exception {
        String ip = frontendIpFor("routine_load_jobs", true);
        int port = frontendPortFor("routine_load_jobs", true);
        Assertions.assertEquals(MASTER_HOST, ip,
                "routine_load_jobs schema scan should call back into the master FE");
        Assertions.assertEquals(MASTER_RPC_PORT, port);
    }

    @Test
    public void testRoutineLoadJobsScanFromLocalFeWhenDisabled() throws Exception {
        Assertions.assertEquals(FrontendOptions.getLocalHostAddress(),
                frontendIpFor("routine_load_jobs", false),
                "disabling the variable should keep the local FE callback");
    }

    @Test
    public void testTablesStillScanFromMasterFe() throws Exception {
        Assertions.assertEquals(MASTER_HOST, frontendIpFor("tables", true),
                "the existing information_schema.tables behavior must be preserved");
    }

    @Test
    public void testOtherSchemaTableStillUsesLocalFe() throws Exception {
        Assertions.assertEquals(FrontendOptions.getLocalHostAddress(),
                frontendIpFor("load_jobs", true),
                "only the opted-in tables should switch to master");
    }

    private static String frontendIpFor(String tableName, boolean fromMaster) throws Exception {
        return buildNode(tableName, fromMaster).schema_scan_node.ip;
    }

    private static int frontendPortFor(String tableName, boolean fromMaster) throws Exception {
        return buildNode(tableName, fromMaster).schema_scan_node.port;
    }

    private static TPlanNode buildNode(String tableName, boolean fromMaster) throws Exception {
        ConnectContext.get().getSessionVariable().enableSchemaScanFromMasterFe = fromMaster;
        TupleDescriptor desc = Mockito.mock(TupleDescriptor.class);
        Mockito.when(desc.getId()).thenReturn(new TupleId(1));
        TableIf table = Mockito.mock(TableIf.class);
        Mockito.when(table.getName()).thenReturn(tableName);
        DatabaseIf<?> database = Mockito.mock(DatabaseIf.class);
        CatalogIf<?> catalog = Mockito.mock(CatalogIf.class);
        Mockito.when(catalog.getName()).thenReturn("internal");
        Mockito.doReturn(catalog).when(database).getCatalog();
        Mockito.when(table.getDatabase()).thenReturn(database);
        Mockito.when(desc.getTable()).thenReturn(table);

        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            Env env = Mockito.mock(Env.class);
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            Mockito.when(env.getMasterHost()).thenReturn(MASTER_HOST);
            Mockito.when(env.getMasterRpcPort()).thenReturn(MASTER_RPC_PORT);
            SchemaScanNode node = new SchemaScanNode(new PlanNodeId(1), desc, "internal",
                    "information_schema", tableName, null, ScanContext.EMPTY);
            node.finalizeForNereids();
            TPlanNode thriftNode = new TPlanNode();
            node.toThrift(thriftNode);
            return thriftNode;
        }
    }
}
