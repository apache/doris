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

package org.apache.doris.catalog.authorizer.ranger.hive;

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Env;
import org.apache.doris.mysql.privilege.Auth;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import org.apache.ranger.authorization.hadoop.config.RangerPluginConfig;
import org.apache.ranger.plugin.policyengine.RangerAccessRequestImpl;
import org.apache.ranger.plugin.policyengine.RangerPluginContext;
import org.apache.ranger.plugin.policyengine.RangerPolicyEngine;
import org.apache.ranger.plugin.service.RangerAuthContext;
import org.apache.ranger.plugin.service.RangerBasePlugin;
import org.apache.ranger.plugin.util.RangerUserStore;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.Collections;

public class RangerHiveAccessControllerTest {
    @Test
    public void testRangerAccessTypeMapping() {
        Assert.assertEquals("select", RangerHiveAccessController.toRangerAccessType(HiveAccessType.SELECT));
        Assert.assertEquals("update", RangerHiveAccessController.toRangerAccessType(HiveAccessType.UPDATE));
        Assert.assertEquals(RangerPolicyEngine.ANY_ACCESS,
                RangerHiveAccessController.toRangerAccessType(HiveAccessType.USE));
    }

    @Test
    public void testPolicyRequestsUseLowerCaseSelect() throws Exception {
        RangerHiveAccessController controller = Mockito.mock(
                RangerHiveAccessController.class, Mockito.CALLS_REAL_METHODS);
        RangerBasePlugin plugin = Mockito.mock(RangerBasePlugin.class);
        UserIdentity currentUser = UserIdentity.createAnalyzedUserIdentWithIp("user", "%");
        RangerAccessRequestImpl rowFilterRequest = new RangerAccessRequestImpl();
        RangerAccessRequestImpl dataMaskRequest = new RangerAccessRequestImpl();

        Mockito.doReturn(rowFilterRequest, dataMaskRequest).when(controller).createRequest(currentUser);
        Mockito.doReturn(plugin).when(controller).getPlugin();

        controller.evalRowFilterPolicies(currentUser, "catalog", "database", "table");
        controller.evalDataMaskPolicy(currentUser, "catalog", "database", "table", "column");

        Assert.assertEquals("select", rowFilterRequest.getAccessType());
        Assert.assertEquals("select", dataMaskRequest.getAccessType());
    }

    /**
     * Groups, unlike roles, are not the engine's to know: Doris has none, so they are Ranger's own, read out
     * of the user store the plugin downloads - which for a Hive service is where its policies' groups come
     * from in the first place. Without them every policy item written against a group is dead to Doris.
     */
    @Test
    public void testRequestCarriesTheGroupsOfRangersUserStore() {
        RangerHiveAccessController controller = Mockito.mock(
                RangerHiveAccessController.class, Mockito.CALLS_REAL_METHODS);
        // The plugin context as the policy engine leaves it once the user store enricher has run.
        RangerPluginContext pluginContext = new RangerPluginContext(
                new RangerPluginConfig("hive", "hive", null, null, null, null));
        pluginContext.setAuthContext(new RangerAuthContext(null, null, null, new RangerUserStore(1L, null, null,
                ImmutableMap.of("user1", ImmutableSet.of("analysts", "etl")))));
        RangerBasePlugin plugin = Mockito.mock(RangerBasePlugin.class);
        Mockito.doReturn(pluginContext).when(plugin).getPluginContext();
        Mockito.doReturn(plugin).when(controller).getPlugin();

        // createRequest() reads the user's Doris roles from the Env.
        Env env = Mockito.mock(Env.class);
        Auth auth = Mockito.mock(Auth.class);
        Mockito.when(env.getAuth()).thenReturn(auth);
        Mockito.when(auth.getRolesByUser(Mockito.any(), Mockito.anyBoolean())).thenReturn(Collections.emptySet());
        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            Assert.assertEquals(ImmutableSet.of("analysts", "etl"), controller.createRequest(
                    UserIdentity.createAnalyzedUserIdentWithIp("user1", "%")).getUserGroups());
            Assert.assertTrue("a user the store does not know", controller.createRequest(
                    UserIdentity.createAnalyzedUserIdentWithIp("nobody", "%")).getUserGroups().isEmpty());
        }
    }
}
