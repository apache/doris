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
import org.apache.doris.common.Config;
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
    public void testRoutineLoadJobsScanFromLocalFeWhenMasterUnavailable() throws Exception {
        assertLocalFallback("routine_load_jobs");
    }

    @Test
    public void testTablesScanFromLocalFeWhenMasterUnavailable() throws Exception {
        assertLocalFallback("tables");
    }

    // A readable follower can be not ready (ignore_meta_check=true or UNKNOWN transition),
    // in which case Env returns an empty master host and port 0.
    private static void assertLocalFallback(String tableName) throws Exception {
        TPlanNode node = buildNode(tableName, "", 0);
        Assertions.assertEquals(FrontendOptions.getLocalHostAddress(), node.schema_scan_node.ip);
        Assertions.assertEquals(Config.rpc_port, node.schema_scan_node.port);
    }

    private static TPlanNode buildNode(String tableName, String masterHost, int masterRpcPort) throws Exception {
        ConnectContext.get().getSessionVariable().enableSchemaScanFromMasterFe = true;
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
            Mockito.when(env.getMasterHost()).thenReturn(masterHost);
            Mockito.when(env.getMasterRpcPort()).thenReturn(masterRpcPort);
            SchemaScanNode node = new SchemaScanNode(new PlanNodeId(1), desc, "internal",
                    "information_schema", tableName, null, ScanContext.EMPTY);
            node.finalizeForNereids();
            TPlanNode thriftNode = new TPlanNode();
            node.toThrift(thriftNode);
            return thriftNode;
        }
    }
}
