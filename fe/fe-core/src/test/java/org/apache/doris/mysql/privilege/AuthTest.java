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
import org.apache.doris.analysis.TablePattern;
import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.AccessPrivilege;
import org.apache.doris.catalog.AccessPrivilegeWithCols;
import org.apache.doris.catalog.Env;
import org.apache.doris.common.DdlException;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.nereids.trees.plans.commands.RevokeTablePrivilegeCommand;
import org.apache.doris.persist.PrivInfo;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.utframe.TestWithFeService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

public class AuthTest extends TestWithFeService {
    private static final Set<String> GRANTED_COLUMNS = Set.of("first_col", "second_col", "third_col");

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

        ConnectContext ctx = new ConnectContext();
        ctx.setCurrentUserIdentity(tempUserIdentity);
        ctx.setThreadLocalInfo();
        try {
            ctx.setAuthenticatedRoles(Collections.singleton("jit_role_auth_test"));
            Assertions.assertTrue(Env.getCurrentEnv().getAccessManager()
                    .checkDbPriv(ctx, InternalCatalog.INTERNAL_CATALOG_NAME, "test", PrivPredicate.SELECT));
        } finally {
            ConnectContext.remove();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testRevokeTableAndColumnPrivileges(boolean directUser) throws Exception {
        connectContext.setThreadLocalInfo();
        Auth auth = Env.getCurrentEnv().getAuth();
        TablePattern table = revokeTestTable();
        ColPrivilegeKey columnKey = selectColumnKey(table);
        UserIdentity user = directUser ? UserIdentity.createAnalyzedUserIdentWithIp("table_revoke_user", "%") : null;
        String roleName = directUser ? user.toDefaultRoleName() : "table_revoke_role";
        if (directUser) {
            addUser(user.getUser(), false);
        } else {
            createRole(roleName);
        }
        auth.replayGrant(new PrivInfo(user, table, PrivBitSet.of(Privilege.LOAD_PRIV, Privilege.DROP_PRIV),
                null, roleName, Map.of(columnKey, GRANTED_COLUMNS)));

        List<AccessPrivilegeWithCols> privileges = List.of(new AccessPrivilegeWithCols(AccessPrivilege.LOAD_PRIV),
                new AccessPrivilegeWithCols(AccessPrivilege.SELECT_PRIV, List.of("first_col")));
        new RevokeTablePrivilegeCommand(privileges, table, Optional.ofNullable(user),
                directUser ? Optional.empty() : Optional.of(roleName)).run(connectContext, null);

        Role role = auth.getRoleByName(roleName);
        assertTablePrivileges(role, table, Set.of(Privilege.DROP_PRIV));
        Assertions.assertEquals(Set.of("second_col", "third_col"), role.getColPrivMap().get(columnKey));
    }

    @Test
    public void testReplayTableAndColumnRevocations() throws Exception {
        Auth auth = Env.getCurrentEnv().getAuth();
        String roleName = "table_revoke_replay_role";
        TablePattern table = revokeTestTable();
        ColPrivilegeKey columnKey = selectColumnKey(table);
        auth.replayGrant(new PrivInfo(null, table, PrivBitSet.of(Privilege.LOAD_PRIV, Privilege.DROP_PRIV),
                null, roleName, Map.of(columnKey, GRANTED_COLUMNS)));
        Role role = auth.getRoleByName(roleName);

        PrivInfo mixed = new PrivInfo(null, table, PrivBitSet.of(Privilege.LOAD_PRIV),
                null, roleName, Map.of(columnKey, Set.of("first_col")));
        auth.replayRevoke(GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(mixed), PrivInfo.class));
        assertTablePrivileges(role, table, Set.of(Privilege.DROP_PRIV));
        Assertions.assertEquals(Set.of("second_col", "third_col"), role.getColPrivMap().get(columnKey));

        auth.replayRevoke(new PrivInfo(null, table, new PrivBitSet(), null, roleName,
                Map.of(columnKey, Set.of("second_col"))));
        assertTablePrivileges(role, table, Set.of(Privilege.DROP_PRIV));
        Assertions.assertEquals(Set.of("third_col"), role.getColPrivMap().get(columnKey));

        auth.replayRevoke(new PrivInfo(null, table, PrivBitSet.of(Privilege.DROP_PRIV), null, roleName, null));
        assertTablePrivileges(role, table, Set.of());
        Assertions.assertEquals(Set.of("third_col"), role.getColPrivMap().get(columnKey));
    }

    @Test
    public void testReplayMixedRevokeWithMissingTableGrant() throws Exception {
        connectContext.setThreadLocalInfo();
        Auth auth = Env.getCurrentEnv().getAuth();
        String roleName = "table_revoke_legacy_role";
        TablePattern table = revokeTestTable();
        ColPrivilegeKey columnKey = selectColumnKey(table);
        auth.replayGrant(new PrivInfo(null, table, PrivBitSet.of(Privilege.LOAD_PRIV),
                null, roleName, Map.of(columnKey, GRANTED_COLUMNS)));
        auth.replayRevoke(new PrivInfo(null, table, PrivBitSet.of(Privilege.LOAD_PRIV),
                null, roleName, Map.of()));
        Role role = auth.getRoleByName(roleName);
        Assertions.assertFalse(role.getTblPatternToPrivs().containsKey(table));
        assertTablePrivileges(role, table, Set.of());

        List<AccessPrivilegeWithCols> privileges = List.of(new AccessPrivilegeWithCols(AccessPrivilege.LOAD_PRIV),
                new AccessPrivilegeWithCols(AccessPrivilege.SELECT_PRIV, List.of("first_col")));
        RevokeTablePrivilegeCommand command = new RevokeTablePrivilegeCommand(privileges, table,
                Optional.empty(), Optional.of(roleName));
        Assertions.assertThrows(DdlException.class, () -> command.run(connectContext, null));
        Assertions.assertEquals(GRANTED_COLUMNS, role.getColPrivMap().get(columnKey));

        PrivInfo historical = new PrivInfo(null, table, PrivBitSet.of(Privilege.LOAD_PRIV),
                null, roleName, Map.of(columnKey, Set.of("first_col")));
        auth.replayRevoke(GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(historical), PrivInfo.class));
        assertTablePrivileges(role, table, Set.of());
        Assertions.assertEquals(Set.of("second_col", "third_col"), role.getColPrivMap().get(columnKey));
    }

    @Test
    public void testRevokeValidationFailurePreservesTableAndColumnPrivileges() throws Exception {
        TablePattern table = revokeTestTable();
        ColPrivilegeKey columnKey = selectColumnKey(table);
        Role role = new Role("table_revoke_validation_role", table, PrivBitSet.of(Privilege.LOAD_PRIV),
                Map.of(columnKey, GRANTED_COLUMNS));

        Assertions.assertThrows(DdlException.class, () -> role.revokePrivs(table,
                PrivBitSet.of(Privilege.LOAD_PRIV, Privilege.NODE_PRIV),
                Map.of(columnKey, Set.of("first_col")), true));
        assertTablePrivileges(role, table, Set.of(Privilege.LOAD_PRIV));
        Assertions.assertEquals(GRANTED_COLUMNS, role.getColPrivMap().get(columnKey));
    }

    private static TablePattern revokeTestTable() throws Exception {
        TablePattern table = new TablePattern(InternalCatalog.INTERNAL_CATALOG_NAME, "test", "table_revoke");
        table.analyze();
        return table;
    }

    private static ColPrivilegeKey selectColumnKey(TablePattern table) {
        return new ColPrivilegeKey(Privilege.SELECT_PRIV, table.getQualifiedCtl(), table.getQualifiedDb(),
                table.getTbl());
    }

    private static void assertTablePrivileges(Role role, TablePattern table, Set<Privilege> expected) {
        PrivBitSet stored = role.getTblPatternToPrivs().getOrDefault(table, new PrivBitSet());
        Assertions.assertEquals(expected, Set.copyOf(stored.toPrivilegeList()));
        PrivBitSet effective = new PrivBitSet();
        role.getTablePrivTable().getPrivs(table.getQualifiedCtl(), table.getQualifiedDb(), table.getTbl(), effective);
        Assertions.assertEquals(expected, Set.copyOf(effective.toPrivilegeList()));
    }
}
