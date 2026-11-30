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

package org.apache.doris.mysql.privilege;

import org.apache.doris.analysis.CompoundPredicate.Operator;
import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Env;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.qe.AutoCloseConnectContext;
import org.apache.doris.utframe.TestWithFeService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.Set;

public class AuthTest extends TestWithFeService {
    @Override
    protected void runBeforeAll() throws Exception {
        createDatabase("test");
    }

    @Test
    public void testMergeRolePriv() throws Exception {
        addUser("u1", true);
        createRole("role1");
        createRole("role2");
        grantPriv("GRANT LOAD_PRIV ON internal.test.* TO ROLE 'role1';");
        grantPriv("GRANT GRANT_PRIV ON internal.test.* TO ROLE 'role2';");

        grantRole("GRANT 'role1','role2' TO 'u1'@'%'");
        boolean hasPriv = Env.getCurrentEnv().getAuth()
                .checkDbPriv(UserIdentity.createAnalyzedUserIdentWithIp("u1", "%"),
                        InternalCatalog.INTERNAL_CATALOG_NAME, "test",
                        PrivPredicate.of(PrivBitSet.of(Privilege.GRANT_PRIV, Privilege.LOAD_PRIV), Operator.AND));
        Assertions.assertTrue(hasPriv);
    }

    @Test
    public void testGetRoleNamesByUserWithLdap() throws Exception {
        addUser("u2", true);
        createRole("role3");
        createRole("role4");

        grantRole("GRANT 'role3','role4' TO 'u2'@'%'");
        Set<String> roleNames = Env.getCurrentEnv().getAuth()
                .getRoleNamesByUserWithLdap(new UserIdentity("u2", "%"), true);
        Assertions.assertEquals(3, roleNames.size());
        roleNames = Env.getCurrentEnv().getAuth().getRoleNamesByUserWithLdap(new UserIdentity("u2", "%"), false);
        Assertions.assertEquals(2, roleNames.size());
    }

    @Test
    public void testCheckDbPrivWithSessionMappedRoleForTempUser() throws Exception {
        createRole("jit_role_auth_test");
        grantPriv("GRANT SELECT_PRIV ON internal.test.* TO ROLE 'jit_role_auth_test';");

        UserIdentity tempUserIdentity = UserIdentity.createAnalyzedUserIdentWithIp("jit_user", "%");
        Assertions.assertFalse(Env.getCurrentEnv().getAuth().checkDbPriv(tempUserIdentity,
                InternalCatalog.INTERNAL_CATALOG_NAME, "test", PrivPredicate.SELECT));

        AccessControllerManager manager = Env.getCurrentEnv().getAccessManager();
        Auth auth = manager.getAuth();
        try (AutoCloseConnectContext requester = new AutoCloseConnectContext();
                AutoCloseConnectContext worker = new AutoCloseConnectContext()) {
            requester.connectContext.setCurrentUserIdentity(tempUserIdentity);
            worker.connectContext.setCurrentUserIdentity(tempUserIdentity);
            Set<String> mappedRole = Collections.singleton("jit_role_auth_test");
            worker.connectContext.setAuthenticatedRoles(mappedRole);
            Assertions.assertFalse(manager.checkDbPriv(requester.connectContext,
                    InternalCatalog.INTERNAL_CATALOG_NAME, "test", PrivPredicate.SELECT));
            Assertions.assertTrue(auth.checkDbPriv(tempUserIdentity,
                    InternalCatalog.INTERNAL_CATALOG_NAME, "test", PrivPredicate.SELECT));

            requester.connectContext.setAuthenticatedRoles(mappedRole);
            worker.connectContext.setAuthenticatedRoles(Collections.emptySet());
            Assertions.assertTrue(manager.checkDbPriv(requester.connectContext,
                    InternalCatalog.INTERNAL_CATALOG_NAME, "test", PrivPredicate.SELECT));
            Assertions.assertFalse(auth.checkDbPriv(tempUserIdentity,
                    InternalCatalog.INTERNAL_CATALOG_NAME, "test", PrivPredicate.SELECT));
        }
    }

}
