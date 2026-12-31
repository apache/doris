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

import org.apache.doris.analysis.ResourceTypeEnum;
import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.cloud.CacheHotspotManager;
import org.apache.doris.cloud.catalog.CloudEnv;
import org.apache.doris.cloud.system.CloudSystemInfoService;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.common.UserException;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.mysql.privilege.AccessControllerManager;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.qe.ConnectContext;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

public class WarmUpClusterCommandTest {
    private final ConnectContext context = Mockito.mock(ConnectContext.class);
    private final AccessControllerManager access = Mockito.mock(AccessControllerManager.class);
    private final CacheHotspotManager hotspots = Mockito.mock(CacheHotspotManager.class);
    private MockedStatic<Env> envStatic;
    private MockedStatic<Config> config;

    @BeforeEach
    public void setUp() {
        CloudEnv env = Mockito.mock(CloudEnv.class);
        CloudSystemInfoService groups = Mockito.mock(CloudSystemInfoService.class);
        Mockito.when(groups.containClusterName("src")).thenReturn(true);
        Mockito.when(groups.containClusterName("dst")).thenReturn(true);
        Mockito.when(env.getCacheHotspotMgr()).thenReturn(hotspots);
        Mockito.when(env.getAccessManager()).thenReturn(access);
        Mockito.when(context.getCurrentUserIdentity()).thenReturn(UserIdentity.ROOT);
        Mockito.when(access.checkCloudPriv(Mockito.eq(UserIdentity.ROOT), Mockito.anyString(),
                Mockito.eq(PrivPredicate.USAGE), Mockito.eq(ResourceTypeEnum.CLUSTER))).thenReturn(true);

        envStatic = Mockito.mockStatic(Env.class);
        envStatic.when(Env::getCurrentEnv).thenReturn(env);
        envStatic.when(Env::getCurrentSystemInfo).thenReturn(groups);
        config = Mockito.mockStatic(Config.class, Mockito.CALLS_REAL_METHODS);
        config.when(Config::isCloudMode).thenReturn(true);
    }

    @AfterEach
    public void tearDown() {
        config.close();
        envStatic.close();
    }

    private WarmUpClusterCommand parse(String sql) {
        return (WarmUpClusterCommand) new NereidsParser().parseSingle(sql);
    }

    @ParameterizedTest
    @ValueSource(strings = {"CLUSTER", "COMPUTE GROUP"})
    public void testWarmUpByComputeGroup(String keyword) throws Exception {
        WarmUpClusterCommand command = parse("WARM UP " + keyword + " dst WITH " + keyword + " src");
        command.validate(context);
        Assertions.assertEquals("src", command.getSrcCluster());
        Assertions.assertEquals("dst", command.getDstCluster());
        Assertions.assertFalse(command.isWarmUpWithTable());
        Assertions.assertFalse(command.isForce());
        Assertions.assertTrue(command.getProperties().isEmpty());
    }

    @Test
    public void testInvalidComputeGroups() {
        assertInvalid("WARM UP CLUSTER dst WITH CLUSTER missing", "srcClusterName doesn't exist");
        assertInvalid("WARM UP CLUSTER missing WITH CLUSTER src", "dstClusterName missing doesn't exist");
        assertInvalid("WARM UP CLUSTER src WITH CLUSTER src", "is same with srcClusterName");
    }

    private void assertInvalid(String sql, String message) {
        WarmUpClusterCommand command = parse(sql);
        AnalysisException error = Assertions.assertThrows(AnalysisException.class, () -> command.validate(context));
        Assertions.assertTrue(error.getMessage().contains(message), error.getMessage());
    }

    @Test
    public void testWarmUpWithTable() throws Exception {
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        Database db = Mockito.mock(Database.class);
        envStatic.when(Env::getCurrentInternalCatalog).thenReturn(catalog);
        Mockito.when(catalog.getDbNullable("db1")).thenReturn(db);
        Mockito.when(db.getTableNullable("orders")).thenReturn(Mockito.mock(OlapTable.class));
        Mockito.when(access.checkTblPriv(context, InternalCatalog.INTERNAL_CATALOG_NAME,
                "db1", "orders", PrivPredicate.SELECT)).thenReturn(true);
        WarmUpClusterCommand command = parse("WARM UP CLUSTER dst WITH TABLE internal.db1.orders");
        command.validate(context);
        Assertions.assertEquals(1, command.getTables().size());
    }

    @Test
    public void testNonCloudMode() {
        config.when(Config::isCloudMode).thenReturn(false);
        WarmUpClusterCommand command = parse("WARM UP CLUSTER dst WITH CLUSTER src");
        UserException error = Assertions.assertThrows(UserException.class, () -> command.validate(context));
        Assertions.assertTrue(error.getMessage().contains("cloud mode"), error.getMessage());
    }
}
