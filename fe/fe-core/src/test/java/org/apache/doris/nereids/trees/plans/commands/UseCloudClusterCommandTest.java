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

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Env;
import org.apache.doris.cloud.catalog.CloudComputeGroupMeta;
import org.apache.doris.cloud.system.CloudSystemInfoService;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.mysql.privilege.Auth;
import org.apache.doris.mysql.privilege.Role;
import org.apache.doris.nereids.trees.plans.commands.use.UseCloudClusterCommand;
import org.apache.doris.qe.AutoCloseConnectContext;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.utframe.TestWithFeService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

public class UseCloudClusterCommandTest extends TestWithFeService {
    @Override
    protected void runBeforeAll() throws Exception {
        connectContext.changeDefaultCatalog("dummycatalog");
    }

    @Test
    public void testNotSpecifyCatalog() {
        UseCloudClusterCommand command = new UseCloudClusterCommand("c1", "db1");
        try (AutoCloseConnectContext worker = new AutoCloseConnectContext()) {
            worker.connectContext.changeDefaultCatalog("other");
            Assertions.assertEquals("dummycatalog", command.getAuthCatalogName(connectContext));
        }
    }

    @Test
    public void testSpecifyCatalog() {
        UseCloudClusterCommand command = new UseCloudClusterCommand("c1", "db1", "ctl1");
        Assertions.assertEquals("ctl1", command.getAuthCatalogName(connectContext));
    }

    @Test
    void cloudCommandsUseRolesOfTheRequestSession() throws Exception {
        Env env = Mockito.mock(Env.class);
        Auth auth = Mockito.mock(Auth.class);
        Mockito.when(env.getAccessManager()).thenReturn(Env.getCurrentEnv().getAccessManager());
        Mockito.when(env.getAuth()).thenReturn(auth);
        Mockito.when(auth.getCloudClusterUsers("c1")).thenReturn(new ArrayList<>(List.of("reader", "other")));
        CloudSystemInfoService cloud = Mockito.mock(CloudSystemInfoService.class);
        Mockito.when(cloud.getCloudClusterNames()).thenReturn(new ArrayList<>(List.of("c1")));
        Mockito.when(cloud.getComputeGroupByName("c1")).thenReturn(
                new CloudComputeGroupMeta("1", "c1", CloudComputeGroupMeta.ComputeTypeEnum.COMPUTE));
        try (AutoCloseConnectContext request = new AutoCloseConnectContext();
                AutoCloseConnectContext worker = new AutoCloseConnectContext();
                MockedStatic<Env> environments = Mockito.mockStatic(Env.class);
                MockedStatic<Config> config = Mockito.mockStatic(Config.class, Mockito.CALLS_REAL_METHODS)) {
            environments.when(Env::getCurrentEnv).thenReturn(env);
            environments.when(Env::getCurrentSystemInfo).thenReturn(cloud);
            config.when(Config::isCloudMode).thenReturn(true);
            UserIdentity user = UserIdentity.createAnalyzedUserIdentWithIp("reader", "%");
            request.connectContext.setCurrentUserIdentity(user);
            worker.connectContext.setCurrentUserIdentity(user);
            request.connectContext.setCloudCluster("c1");
            request.connectContext.setAuthenticatedRoles(Set.of(Role.ADMIN_ROLE));

            UseCloudClusterCommand use = new UseCloudClusterCommand("c1");
            use.validate(request.connectContext);
            ShowClustersCommand show = new ShowClustersCommand(false);
            Assertions.assertEquals("reader, other", show.doRun(request.connectContext, null)
                    .getResultRows().get(0).get(2));

            request.connectContext.setAuthenticatedRoles(Set.of());
            worker.connectContext.setAuthenticatedRoles(Set.of(Role.ADMIN_ROLE));
            Assertions.assertThrows(AnalysisException.class, () -> use.validate(request.connectContext));
            Assertions.assertTrue(show.doRun(request.connectContext, null).getResultRows().isEmpty());
            Assertions.assertSame(worker.connectContext, ConnectContext.get());
        }
    }
}
