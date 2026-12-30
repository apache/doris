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
import org.apache.doris.catalog.SchemaTable;
import org.apache.doris.common.Config;
import org.apache.doris.common.UserException;
import org.apache.doris.datasource.CatalogIf;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.service.FrontendOptions;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TPlanNode;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.Collections;
import java.util.Set;

public class SchemaScanNodeTest {
    private static final String MASTER_HOST = "10.0.0.1";
    private static final int MASTER_RPC_PORT = 9020;
    private static final String LOCAL_HOST = "10.0.0.2";
    private static final int LOCAL_RPC_PORT = 9021;

    private int originalRpcPort;

    @BeforeEach
    public void setUp() {
        originalRpcPort = Config.rpc_port;
        Config.rpc_port = LOCAL_RPC_PORT;
    }

    @AfterEach
    public void tearDown() {
        Config.rpc_port = originalRpcPort;
    }

    @Test
    public void testRoutineLoadJobsRoutesToMasterFeWhenEnabled() throws Exception {
        SessionVariable defaultSv = new SessionVariable();
        Assertions.assertTrue(defaultSv.enableSchemaScanFromMasterFe);

        TPlanNode node = finalizeAndSerialize("routine_load_jobs", true);
        Assertions.assertEquals(MASTER_HOST, node.getSchemaScanNode().getIp());
        Assertions.assertEquals(MASTER_RPC_PORT, node.getSchemaScanNode().getPort());
        Assertions.assertEquals(
                Collections.singletonList(new TNetworkAddress(MASTER_HOST, MASTER_RPC_PORT)),
                node.getSchemaScanNode().getFeAddrList());
    }

    @Test
    public void testRoutineLoadJobsRoutingIsCaseInsensitive() throws Exception {
        TPlanNode node = finalizeAndSerialize("ROUTINE_LOAD_JOBS", true);
        Assertions.assertEquals(MASTER_HOST, node.getSchemaScanNode().getIp());
        Assertions.assertEquals(MASTER_RPC_PORT, node.getSchemaScanNode().getPort());
    }

    @Test
    public void testRoutineLoadJobsRoutesToLocalFeWhenDisabled() throws Exception {
        TPlanNode node = finalizeAndSerialize("routine_load_jobs", false);
        Assertions.assertEquals(LOCAL_HOST, node.getSchemaScanNode().getIp());
        Assertions.assertEquals(LOCAL_RPC_PORT, node.getSchemaScanNode().getPort());
        Assertions.assertEquals(
                Collections.singletonList(new TNetworkAddress(LOCAL_HOST, LOCAL_RPC_PORT)),
                node.getSchemaScanNode().getFeAddrList());
    }

    @Test
    public void testTablesStillRoutesToMasterFeAndOtherTablesRouteToLocalFe() throws Exception {
        TPlanNode tablesNode = finalizeAndSerialize("tables", true);
        Assertions.assertEquals(MASTER_HOST, tablesNode.getSchemaScanNode().getIp());
        Assertions.assertEquals(MASTER_RPC_PORT, tablesNode.getSchemaScanNode().getPort());

        TPlanNode columnsNode = finalizeAndSerialize("columns", true);
        Assertions.assertEquals(LOCAL_HOST, columnsNode.getSchemaScanNode().getIp());
        Assertions.assertEquals(LOCAL_RPC_PORT, columnsNode.getSchemaScanNode().getPort());
    }

    /**
     * A scan the master FE answers is refused for a session narrowed by SU while the master runs another
     * build, which could not apply the role subset; a scan this FE answers is not.
     */
    @Test
    public void testNarrowedSessionIsRefusedAtAMasterOfAnotherBuild() throws Exception {
        for (String tableName : new String[] {"tables", "routine_load_jobs"}) {
            UserException refused = Assertions.assertThrows(UserException.class,
                    () -> finalizeAndSerialize(tableName, true, Collections.singleton("tenant"), false));
            Assertions.assertTrue(refused.getMessage().contains("different FE build"), refused.getMessage());

            TPlanNode sameBuild = finalizeAndSerialize(tableName, true, Collections.singleton("tenant"), true);
            Assertions.assertEquals(MASTER_HOST, sameBuild.getSchemaScanNode().getIp());
            Assertions.assertEquals(Collections.singleton("tenant"), sameBuild.getSchemaScanNode().getCurrentRoles());

            TPlanNode local = finalizeAndSerialize(tableName, false, Collections.singleton("tenant"), false);
            Assertions.assertEquals(LOCAL_HOST, local.getSchemaScanNode().getIp());

            TPlanNode notNarrowed = finalizeAndSerialize(tableName, true, null, false);
            Assertions.assertEquals(MASTER_HOST, notNarrowed.getSchemaScanNode().getIp());
            Assertions.assertFalse(notNarrowed.getSchemaScanNode().isSetCurrentRoles());
        }
    }

    private TPlanNode finalizeAndSerialize(String tableName, boolean enableFromMaster) throws Exception {
        return finalizeAndSerialize(tableName, enableFromMaster, null, true);
    }

    private TPlanNode finalizeAndSerialize(String tableName, boolean enableFromMaster, Set<String> narrowedRoles,
            boolean masterRunsSameBuild) throws Exception {
        SessionVariable sv = new SessionVariable();
        sv.enableSchemaScanFromMasterFe = enableFromMaster;
        ConnectContext ctx = Mockito.mock(ConnectContext.class);
        Mockito.when(ctx.getSessionVariable()).thenReturn(sv);
        Mockito.when(ctx.getCurrentUserIdentityForRpc()).thenReturn(UserIdentity.ROOT.toThrift());
        Mockito.when(ctx.isSessionRoleNarrowed()).thenReturn(narrowedRoles != null);
        Mockito.when(ctx.getSessionRoleOverride()).thenReturn(narrowedRoles);

        SchemaTable table = Mockito.mock(SchemaTable.class);
        DatabaseIf<?> db = Mockito.mock(DatabaseIf.class);
        CatalogIf<?> catalog = Mockito.mock(CatalogIf.class);
        Mockito.when(table.getName()).thenReturn(tableName);
        Mockito.doReturn(db).when(table).getDatabase();
        Mockito.when(table.shouldFetchAllFe()).thenReturn(false);
        Mockito.doReturn(catalog).when(db).getCatalog();
        Mockito.when(catalog.getName()).thenReturn("internal");

        TupleDescriptor desc = new TupleDescriptor(new TupleId(0));
        desc.setTable(table);

        Env env = Mockito.mock(Env.class);
        Mockito.when(env.getMasterHost()).thenReturn(MASTER_HOST);
        Mockito.when(env.getMasterRpcPort()).thenReturn(MASTER_RPC_PORT);
        Mockito.when(env.masterRunsSameBuild()).thenReturn(masterRunsSameBuild);

        try (MockedStatic<ConnectContext> ctxMock = Mockito.mockStatic(ConnectContext.class);
                MockedStatic<Env> envMock = Mockito.mockStatic(Env.class);
                MockedStatic<FrontendOptions> optionsMock = Mockito.mockStatic(FrontendOptions.class)) {
            ctxMock.when(ConnectContext::get).thenReturn(ctx);
            envMock.when(Env::getCurrentEnv).thenReturn(env);
            optionsMock.when(FrontendOptions::getLocalHostAddress).thenReturn(LOCAL_HOST);

            SchemaScanNode scanNode = new SchemaScanNode(
                    new PlanNodeId(0), desc, "internal", "information_schema", tableName,
                    Collections.emptyList(), ScanContext.EMPTY);
            scanNode.finalizeForNereids();

            TPlanNode tPlanNode = new TPlanNode();
            scanNode.toThrift(tPlanNode);
            return tPlanNode;
        }
    }
}
