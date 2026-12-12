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

package org.apache.doris.mysql.authenticate.ldap;

import org.apache.doris.analysis.TablePattern;
import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Env;
import org.apache.doris.common.Config;
import org.apache.doris.common.LdapConfig;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.mysql.privilege.Auth;
import org.apache.doris.mysql.privilege.PrivBitSet;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.mysql.privilege.Privilege;
import org.apache.doris.mysql.privilege.Role;
import org.apache.doris.persist.EditLog;
import org.apache.doris.persist.PrivInfo;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Map;
import java.util.Set;

public class LdapManagerTest {

    private static final String USER1 = "user1";
    private static final String USER2 = "user2";
    private static final String LDAP_GROUP_ROLE = "ldap_group_role";
    private static final String LDAP_DEFAULT_ROLE = "ldap_default_role";
    private static final String MISSING_LDAP_DEFAULT_ROLE = "missing_ldap_default_role";

    private LdapClient ldapClient = Mockito.mock(LdapClient.class);
    private String previousAuthenticationType;
    private String[] previousDefaultRoles;

    @BeforeEach
    public void setUp() {
        previousAuthenticationType = Config.authentication_type;
        previousDefaultRoles = LdapConfig.ldap_default_roles;
        Config.authentication_type = "ldap";
        LdapConfig.ldap_default_roles = new String[0];
    }

    @AfterEach
    public void tearDown() {
        Config.authentication_type = previousAuthenticationType;
        LdapConfig.ldap_default_roles = previousDefaultRoles;
        LdapConfig.ldap_allow_empty_pass = false;
    }

    private void mockClient(boolean userExist, boolean passwd) {
        mockClient(userExist, passwd, new ArrayList<>());
    }

    private void mockClient(boolean userExist, boolean passwd, ArrayList<String> groups) {
        Mockito.when(ldapClient.doesUserExist(Mockito.anyString())).thenReturn(userExist);
        Mockito.when(ldapClient.checkPassword(Mockito.anyString(), Mockito.anyString())).thenReturn(passwd);
        Mockito.when(ldapClient.getGroups(Mockito.anyString())).thenReturn(groups);
    }

    private void mockAuth(MockedStatic<Env> envMockedStatic, Role ldapGroupRole, Role ldapDefaultRole) {
        mockAuth(envMockedStatic, ldapGroupRole, ldapDefaultRole, true);
    }

    private void mockAuth(MockedStatic<Env> envMockedStatic, Role ldapGroupRole, Role ldapDefaultRole,
            boolean ldapGroupRoleExists) {
        Env env = Mockito.mock(Env.class);
        Auth auth = Mockito.mock(Auth.class);
        envMockedStatic.when(Env::getCurrentEnv).thenReturn(env);
        Mockito.when(env.getAuth()).thenReturn(auth);
        Mockito.when(auth.doesRoleExist(LDAP_GROUP_ROLE)).thenReturn(ldapGroupRoleExists);
        if (ldapGroupRoleExists) {
            Mockito.when(auth.getRoleByName(LDAP_GROUP_ROLE)).thenReturn(ldapGroupRole);
        }
        Mockito.when(auth.doesRoleExist(LDAP_DEFAULT_ROLE)).thenReturn(true);
        Mockito.when(auth.getRoleByName(LDAP_DEFAULT_ROLE)).thenReturn(ldapDefaultRole);
        Mockito.when(auth.doesRoleExist(MISSING_LDAP_DEFAULT_ROLE)).thenReturn(false);
    }

    @Test
    public void testGetUserInfo() {
        LdapManager ldapManager = new LdapManager();
        Deencapsulation.setField(ldapManager, "ldapClient", ldapClient);
        mockClient(true, true);
        LdapUserInfo ldapUserInfo = ldapManager.getUserInfo(USER1);
        Assertions.assertNotNull(ldapUserInfo);
        String paloRoleString = ldapManager.getUserRoles(USER1).toString();
        Assertions.assertTrue(paloRoleString.contains("information_schema"));
        Assertions.assertTrue(paloRoleString.contains("Select_priv"));

        mockClient(false, false);
        Assertions.assertNull(ldapManager.getUserInfo(USER2));
    }

    @Test
    public void testCheckUserPasswd() {
        LdapManager ldapManager = new LdapManager();
        Deencapsulation.setField(ldapManager, "ldapClient", ldapClient);
        mockClient(true, true);
        Assertions.assertTrue(ldapManager.checkUserPasswd(USER1, "123"));
        LdapUserInfo ldapUserInfo = ldapManager.getUserInfo(USER1);
        Assertions.assertNotNull(ldapUserInfo);
        Assertions.assertTrue(ldapUserInfo.isSetPasswd());
        Assertions.assertEquals("123", ldapUserInfo.getPasswd());

        mockClient(true, false);
        Assertions.assertFalse(ldapManager.checkUserPasswd(USER2, "123"));
    }

    @Test
    public void testCheckUserEmptyPasswdAllowed() throws Exception {
        //test checks - that user with empty ldap password can login with ldap_allow_empty_pass = true
        LdapConfig.ldap_allow_empty_pass = true;
        LdapManager ldapManager = new LdapManager();
        Deencapsulation.setField(ldapManager, "ldapClient", ldapClient);
        mockClient(true, true);
        Assertions.assertTrue(ldapManager.checkUserPasswd(USER1, ""));
        LdapUserInfo ldapUserInfo = ldapManager.getUserInfo(USER1);
        Assertions.assertNotNull(ldapUserInfo);
        Assertions.assertTrue(ldapUserInfo.isSetPasswd());
        Assertions.assertEquals("", ldapUserInfo.getPasswd());
    }

    @Test
    public void testCheckUserEmptyPasswdDisabled() throws Exception {
        //test checks - that login with empty ldap password is prohibited by default
        //corresponding property is set to false - so login with empty password is not allowed
        //if password is not empty - user can login as usual
        LdapManager ldapManager = new LdapManager();
        Deencapsulation.setField(ldapManager, "ldapClient", ldapClient);
        mockClient(true, true);
        Assertions.assertFalse(ldapManager.checkUserPasswd(USER1, ""));

        Assertions.assertTrue(ldapManager.checkUserPasswd(USER1, "123"));
        LdapUserInfo ldapUserInfo = ldapManager.getUserInfo(USER1);
        Assertions.assertNotNull(ldapUserInfo);
        Assertions.assertTrue(ldapUserInfo.isSetPasswd());
        Assertions.assertEquals("123", ldapUserInfo.getPasswd());
    }

    @Test
    public void testCachedEmptyPasswordIsRejectedAfterFlagDisabled() {
        LdapConfig.ldap_allow_empty_pass = true;
        LdapManager ldapManager = new LdapManager();
        Deencapsulation.setField(ldapManager, "ldapClient", ldapClient);
        mockClient(true, true);
        //empty password succeeds and gets cached while the flag is still enabled.
        Assertions.assertTrue(ldapManager.checkUserPasswd(USER1, ""));
        Assertions.assertEquals("", ldapManager.getUserInfo(USER1).getPasswd());

        //once disabled, the cached entry must not short-circuit the new check
        LdapConfig.ldap_allow_empty_pass = false;
        Assertions.assertFalse(ldapManager.checkUserPasswd(USER1, ""));
        //a non-empty password still authenticates against the same cached entry
        Assertions.assertTrue(ldapManager.checkUserPasswd(USER1, "123"));
    }

    @Test
    public void testEmptyPasswordIsRejectedBeforeCacheLookup() throws Exception {
        //the empty password check must run before getUserInfo(), which is what keeps a cached
        //empty password from short-circuiting the check and letting the login through
        LdapManager ldapManager = new LdapManager();
        Deencapsulation.setField(ldapManager, "ldapClient", ldapClient);
        mockClient(true, true);

        LdapManager spyManager = Mockito.spy(ldapManager);
        Assertions.assertFalse(spyManager.checkUserPasswd(USER1, ""));
        Mockito.verify(spyManager, Mockito.times(0)).getUserInfo(USER1);
    }

    @Test
    public void testCheckUserNullPasswd() throws Exception {
        //test check existing feature that user with null ldap password can't login in any case
        //because this is first check in checkUserPasswd() method
        LdapManager ldapManager = new LdapManager();
        Deencapsulation.setField(ldapManager, "ldapClient", ldapClient);
        mockClient(true, true);
        Assertions.assertFalse(ldapManager.checkUserPasswd(USER1, null));
    }

    @Test
    public void testGetUserInfoWithLdapDefaultRolesWithoutLdapGroups() {
        LdapManager ldapManager = new LdapManager();
        Deencapsulation.setField(ldapManager, "ldapClient", ldapClient);
        LdapConfig.ldap_default_roles = new String[] {LDAP_DEFAULT_ROLE, MISSING_LDAP_DEFAULT_ROLE};
        Role ldapGroupRole = new Role(LDAP_GROUP_ROLE);
        Role ldapDefaultRole = new Role(LDAP_DEFAULT_ROLE);
        mockClient(true, true, new ArrayList<>());
        try (MockedStatic<Env> envMockedStatic = Mockito.mockStatic(Env.class)) {
            mockAuth(envMockedStatic, ldapGroupRole, ldapDefaultRole);

            LdapUserInfo ldapUserInfo = ldapManager.getUserInfo(USER1);
            Assertions.assertNotNull(ldapUserInfo);
            Set<Role> roles = ldapManager.getUserRoles(USER1);
            Assertions.assertFalse(roles.contains(ldapGroupRole));
            Assertions.assertTrue(roles.contains(ldapDefaultRole));
            Assertions.assertEquals(2, roles.size());
        }
    }

    @Test
    public void testGetUserInfoWithLdapDefaultRolesWhenLdapGroupRoleMissing() {
        LdapManager ldapManager = new LdapManager();
        Deencapsulation.setField(ldapManager, "ldapClient", ldapClient);
        LdapConfig.ldap_default_roles = new String[] {LDAP_DEFAULT_ROLE, MISSING_LDAP_DEFAULT_ROLE};
        Role ldapGroupRole = new Role(LDAP_GROUP_ROLE);
        Role ldapDefaultRole = new Role(LDAP_DEFAULT_ROLE);
        mockClient(true, true, new ArrayList<>(Arrays.asList(LDAP_GROUP_ROLE)));
        try (MockedStatic<Env> envMockedStatic = Mockito.mockStatic(Env.class)) {
            mockAuth(envMockedStatic, ldapGroupRole, ldapDefaultRole, false);

            LdapUserInfo ldapUserInfo = ldapManager.getUserInfo(USER1);
            Assertions.assertNotNull(ldapUserInfo);
            Set<Role> roles = ldapManager.getUserRoles(USER1);
            Assertions.assertFalse(roles.contains(ldapGroupRole));
            Assertions.assertTrue(roles.contains(ldapDefaultRole));
            Assertions.assertEquals(2, roles.size());
        }
    }

    @Test
    public void testGetUserInfoWithBlankLdapDefaultRoles() {
        LdapManager ldapManager = new LdapManager();
        Deencapsulation.setField(ldapManager, "ldapClient", ldapClient);
        LdapConfig.ldap_default_roles = new String[] {null, "", "   ", LDAP_DEFAULT_ROLE};
        Role ldapGroupRole = new Role(LDAP_GROUP_ROLE);
        Role ldapDefaultRole = new Role(LDAP_DEFAULT_ROLE);
        mockClient(true, true, new ArrayList<>(Arrays.asList(LDAP_GROUP_ROLE)));
        try (MockedStatic<Env> envMockedStatic = Mockito.mockStatic(Env.class)) {
            mockAuth(envMockedStatic, ldapGroupRole, ldapDefaultRole);

            LdapUserInfo ldapUserInfo = ldapManager.getUserInfo(USER1);
            Assertions.assertNotNull(ldapUserInfo);
            Set<Role> roles = ldapManager.getUserRoles(USER1);
            Assertions.assertTrue(roles.contains(ldapGroupRole));
            Assertions.assertTrue(roles.contains(ldapDefaultRole));
            Assertions.assertEquals(3, roles.size());
        }
    }

    @Test
    public void testGetUserInfoWithLdapDefaultRoles() {
        LdapManager ldapManager = new LdapManager();
        Deencapsulation.setField(ldapManager, "ldapClient", ldapClient);
        LdapConfig.ldap_default_roles = new String[] {LDAP_DEFAULT_ROLE, MISSING_LDAP_DEFAULT_ROLE};
        Role ldapGroupRole = new Role(LDAP_GROUP_ROLE);
        Role ldapDefaultRole = new Role(LDAP_DEFAULT_ROLE);
        mockClient(true, true, new ArrayList<>(Arrays.asList(LDAP_GROUP_ROLE)));
        try (MockedStatic<Env> envMockedStatic = Mockito.mockStatic(Env.class)) {
            mockAuth(envMockedStatic, ldapGroupRole, ldapDefaultRole);

            LdapUserInfo ldapUserInfo = ldapManager.getUserInfo(USER1);
            Assertions.assertNotNull(ldapUserInfo);
            Set<Role> roles = ldapManager.getUserRoles(USER1);
            Assertions.assertTrue(roles.contains(ldapGroupRole));
            Assertions.assertTrue(roles.contains(ldapDefaultRole));
            Assertions.assertEquals(3, roles.size());
        }
    }

    @Test
    public void testCachedLdapMembershipUsesCurrentRolePrivileges() throws Exception {
        Auth auth = new Auth();
        LdapManager ldapManager = auth.getLdapManager();
        Deencapsulation.setField(ldapManager, "ldapClient", ldapClient);
        LdapConfig.ldap_default_roles = new String[] {LDAP_DEFAULT_ROLE};
        mockClient(true, true, new ArrayList<>(Arrays.asList(LDAP_GROUP_ROLE)));
        UserIdentity user = UserIdentity.createAnalyzedUserIdentWithIp(USER1, "%");
        TablePattern pattern = new TablePattern("audit_db", "audit_table");
        pattern.analyze();
        PrivInfo groupRole = new PrivInfo(LDAP_GROUP_ROLE, "");
        Env env = Mockito.mock(Env.class);
        Mockito.when(env.getAuth()).thenReturn(auth);
        Mockito.when(env.getEditLog()).thenReturn(Mockito.mock(EditLog.class));

        try (MockedStatic<Env> currentEnv = Mockito.mockStatic(Env.class)) {
            currentEnv.when(Env::getCurrentEnv).thenReturn(env);
            auth.replayCreateRole(groupRole);
            auth.replayCreateRole(new PrivInfo(LDAP_DEFAULT_ROLE, ""));
            auth.replayGrant(rolePrivilege(pattern, Privilege.LOAD_PRIV, LDAP_DEFAULT_ROLE));
            auth.replayGrant(rolePrivilege(pattern, Privilege.SELECT_PRIV, LDAP_GROUP_ROLE));

            String password = "synthetic-ldap-password";
            Assertions.assertTrue(ldapManager.checkUserPasswd(USER1, password));
            Assertions.assertTrue(hasTablePrivilege(auth, user, PrivPredicate.SELECT));

            auth.replayRevoke(rolePrivilege(pattern, Privilege.SELECT_PRIV, LDAP_GROUP_ROLE));
            Assertions.assertFalse(hasTablePrivilege(auth, user, PrivPredicate.SELECT));
            auth.replayGrant(rolePrivilege(pattern, Privilege.SELECT_PRIV, LDAP_GROUP_ROLE));
            Assertions.assertTrue(hasTablePrivilege(auth, user, PrivPredicate.SELECT));

            auth.dropRole(LDAP_GROUP_ROLE, false);
            Assertions.assertFalse(hasTablePrivilege(auth, user, PrivPredicate.SELECT));
            Assertions.assertTrue(hasTablePrivilege(auth, user, PrivPredicate.LOAD));
            Assertions.assertTrue(ldapManager.checkUserPasswd(USER1, password));
            Assertions.assertTrue(ldapManager.getUserRoles(USER1).stream()
                    .anyMatch(role -> LdapManager.LDAP_DEFAULT_ROLE.equals(role.getRoleName())));

            auth.replayCreateRole(groupRole);
            Assertions.assertFalse(hasTablePrivilege(auth, user, PrivPredicate.SELECT));
            auth.replayGrant(rolePrivilege(pattern, Privilege.SELECT_PRIV, LDAP_GROUP_ROLE));
            Assertions.assertTrue(hasTablePrivilege(auth, user, PrivPredicate.SELECT));
            auth.replayDropRole(groupRole);
            Assertions.assertFalse(hasTablePrivilege(auth, user, PrivPredicate.SELECT));
            Assertions.assertTrue(hasTablePrivilege(auth, user, PrivPredicate.LOAD));
            Assertions.assertTrue(hasTablePrivilege(auth, UserIdentity.ROOT, PrivPredicate.SELECT));
        }
        Mockito.verify(ldapClient, Mockito.times(1)).getGroups(USER1);
        Mockito.verify(ldapClient, Mockito.times(1)).checkPassword(USER1, "synthetic-ldap-password");
    }

    private static PrivInfo rolePrivilege(TablePattern pattern, Privilege privilege, String role) {
        return new PrivInfo(null, pattern, PrivBitSet.of(privilege), null, role, Map.of());
    }

    private static boolean hasTablePrivilege(Auth auth, UserIdentity user, PrivPredicate privilege) {
        return Deencapsulation.invoke(auth, "checkTblPriv", user, InternalCatalog.INTERNAL_CATALOG_NAME,
                "audit_db", "audit_table", privilege);
    }
}
