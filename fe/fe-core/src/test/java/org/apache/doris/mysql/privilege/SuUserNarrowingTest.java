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
import org.apache.doris.analysis.PassVar;
import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.authorization.AccessAction;
import org.apache.doris.authorization.AccessContext;
import org.apache.doris.authorization.AccessDeniedException;
import org.apache.doris.authorization.AccessRequirement;
import org.apache.doris.authorization.AccessRequirements;
import org.apache.doris.authorization.AuthorizedResource;
import org.apache.doris.authorization.AuthorizedSubject;
import org.apache.doris.authorization.spi.AuthorizationPlugin;
import org.apache.doris.catalog.Env;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.common.proc.AuthProcDir;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.mtmv.MTMVPlanUtil;
import org.apache.doris.mysql.authenticate.ldap.LdapManager;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.plans.commands.Command;
import org.apache.doris.nereids.trees.plans.commands.CreateJobCommand;
import org.apache.doris.nereids.trees.plans.commands.CreateWorkloadGroupCommand;
import org.apache.doris.nereids.trees.plans.commands.ExportCommand;
import org.apache.doris.nereids.trees.plans.commands.GrantResourcePrivilegeCommand;
import org.apache.doris.nereids.trees.plans.commands.ShowCharsetCommand;
import org.apache.doris.nereids.trees.plans.commands.SuUserCommand;
import org.apache.doris.nereids.trees.plans.commands.info.CreateRoutineLoadInfo;
import org.apache.doris.nereids.trees.plans.commands.info.SetPassVarOp;
import org.apache.doris.nereids.trees.plans.commands.info.SetUserPropertyVarOp;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.utframe.TestWithFeService;

import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/**
 * SU (session-narrowed identity switch) acceptance tests:
 * (a) a narrowed session loses the target's personal grants (override REPLACES the role union);
 * (c) re-SU is refused; (d) a session that skips SU keeps only the switcher's own grants;
 * (f) narrowing never leaks into checks of OTHER identities; (g) the narrowed session keeps the
 * person's own WORKLOAD GROUP usage (placement follows the person; never wider than their own
 * session); plus the PROXY_PRIV gate, the target-grants ceiling, the parser round trip and the
 * no-ConnectContext metadata-RPC path.
 * The row policies of a narrowed session are pinned on the planned filter here; audit coverage belongs to
 * the regression suite.
 */
public class SuUserNarrowingTest extends TestWithFeService {

    private static final String CTL = InternalCatalog.INTERNAL_CATALOG_NAME;

    @Override
    protected void runBeforeAll() throws Exception {
        // GRANT validates database existence on the internal catalog
        createDatabase("test");
        createDatabase("perso");
        createDatabase("perso2");
    }

    private UserIdentity ident(String name) {
        return UserIdentity.createAnalyzedUserIdentWithIp(name, "%");
    }

    private boolean canSelectDb(UserIdentity user, String db) {
        return Env.getCurrentEnv().getAuth().checkDbPriv(user, CTL, db, PrivPredicate.SELECT);
    }

    private boolean canSelectInfoSchema(UserIdentity user) {
        return Env.getCurrentEnv().getAuth().checkDbPriv(user, CTL,
                org.apache.doris.catalog.InfoSchemaDb.DATABASE_NAME, PrivPredicate.SELECT);
    }

    private boolean canUseWorkloadGroup(UserIdentity user, String wg) {
        return Env.getCurrentEnv().getAuth().checkWorkloadGroupPriv(user, wg, PrivPredicate.USAGE);
    }

    private void createWorkloadGroup(String name) throws Exception {
        LogicalPlan plan = new NereidsParser().parseSingle("CREATE WORKLOAD GROUP IF NOT EXISTS " + name
                + " PROPERTIES ('min_memory_percent'='10', 'max_memory_percent'='30%')");
        Assertions.assertTrue(plan instanceof CreateWorkloadGroupCommand);
        ((CreateWorkloadGroupCommand) plan).run(connectContext, null);
    }

    private void grantWorkloadGroupUsage(String sql) throws Exception {
        LogicalPlan plan = new NereidsParser().parseSingle(sql);
        Assertions.assertTrue(plan instanceof GrantResourcePrivilegeCommand);
        ((GrantResourcePrivilegeCommand) plan).run(connectContext, null);
    }

    /** A session of a service account that holds nothing but the right to switch. */
    private ConnectContext proxySession(String switcher) throws Exception {
        addUser(switcher, true);
        grantPriv("GRANT PROXY_PRIV ON *.*.* TO '" + switcher + "'@'%';");
        ConnectContext ctx = new ConnectContext();
        ctx.setCurrentUserIdentity(ident(switcher));
        ctx.setRemoteIP("127.0.0.1");
        ctx.setThreadLocalInfo();
        return ctx;
    }

    /** Runs an administrative statement on the test's admin session, then restores the thread's context. */
    private void runAsAdmin(String sql) throws Exception {
        LogicalPlan plan = new NereidsParser().parseSingle(sql);
        Assertions.assertTrue(plan instanceof Command, sql);
        ConnectContext current = ConnectContext.get();
        connectContext.setThreadLocalInfo();
        try {
            ((Command) plan).run(connectContext, new StmtExecutor(connectContext, sql));
        } finally {
            current.setThreadLocalInfo();
        }
    }

    private static String shownRoles(UserIdentity user) {
        return Env.getCurrentEnv().getAuth().getAuthInfo(user).get(0).get(AuthProcDir.TITLE_NAMES.indexOf("Roles"));
    }

    private static void assertSwitchRefused(ConnectContext ctx, UserIdentity target, String role) {
        Assertions.assertThrows(AnalysisException.class, () ->
                new SuUserCommand(target, Collections.singletonList(role), null).run(ctx, null));
        // a refused switch leaves the session exactly as it was
        Assertions.assertNull(ctx.getAuthenticatedIdentity());
        Assertions.assertFalse(ctx.isSessionRoleNarrowed());
    }

    @Test
    public void testOverrideReplacesRoleUnionAndDoesNotLeak() throws Exception {
        addUser("alice", true);
        addUser("bystander", true);
        createRole("space_a");
        createRole("bystander_r");
        grantPriv("GRANT SELECT_PRIV ON internal.test.* TO ROLE 'space_a';");
        grantRole("GRANT 'space_a' TO 'alice'@'%'");
        grantRole("GRANT 'bystander_r' TO 'bystander'@'%'");
        // personal (default-role) grant on another db
        grantPriv("GRANT SELECT_PRIV ON internal.perso.* TO 'alice'@'%';");

        UserIdentity alice = ident("alice");
        ConnectContext ctx = new ConnectContext();
        ctx.setCurrentUserIdentity(alice);
        ctx.setThreadLocalInfo();
        try {
            // un-narrowed: personal + role grants both live
            Assertions.assertTrue(canSelectDb(alice, "perso"));
            Assertions.assertTrue(canSelectDb(alice, "test"));

            ctx.setSessionRoleOverride(Collections.singleton("space_a"));
            // (a) the override REPLACES everything: the personal grant is gone...
            Assertions.assertFalse(canSelectDb(alice, "perso"));
            // ...while the requested role's grants remain
            Assertions.assertTrue(canSelectDb(alice, "test"));

            // (f) checks against OTHER identities are untouched by this session's narrowing
            Set<String> bystanderRoles = Env.getCurrentEnv().getAuth()
                    .getRoleNamesByUserWithLdap(ident("bystander"), false);
            Assertions.assertTrue(bystanderRoles.contains("bystander_r"));

            // revert restores the full union
            ctx.setSessionRoleOverride(null);
            Assertions.assertTrue(canSelectDb(alice, "perso"));
        } finally {
            connectContext.setThreadLocalInfo();
        }
    }

    @Test
    public void testSuCommandContract() throws Exception {
        addUser("svc", true);
        addUser("bobby", true);
        createRole("r_bobby");
        createRole("r_ungranted");
        createRole("r_svc_only");
        grantRole("GRANT 'r_bobby' TO 'bobby'@'%'");
        grantRole("GRANT 'r_svc_only' TO 'svc'@'%'");

        ConnectContext ctx = new ConnectContext();
        ctx.setCurrentUserIdentity(ident("svc"));
        ctx.setThreadLocalInfo();
        try {
            // gate: neither ADMIN_PRIV nor PROXY_PRIV -> refused; (d) the session stays the service account
            Assertions.assertThrows(AnalysisException.class, () ->
                    new SuUserCommand(new UserIdentity("bobby", "%"),
                            Collections.singletonList("r_bobby"), null).run(ctx, null));
            Assertions.assertNull(ctx.getAuthenticatedIdentity());
            Assertions.assertFalse(canSelectDb(ident("svc"), "test"));

            // PROXY_PRIV is the native gate (ADMIN_PRIV implies it), and it is global-only; the grants
            // themselves run as the test's admin session, not as the service account
            connectContext.setThreadLocalInfo();
            try {
                Assertions.assertThrows(Exception.class,
                        () -> grantPriv("GRANT PROXY_PRIV ON internal.test.* TO 'svc'@'%';"));
                grantPriv("GRANT PROXY_PRIV ON *.*.* TO 'svc'@'%';");
            } finally {
                ctx.setThreadLocalInfo();
            }
            Assertions.assertTrue(Env.getCurrentEnv().getAccessManager().checkGlobalPriv(ctx, PrivPredicate.PROXY));

            // nonexistent target refused
            Assertions.assertThrows(AnalysisException.class, () ->
                    new SuUserCommand(new UserIdentity("ghost", "%"),
                            Collections.singletonList("r_bobby"), null).run(ctx, null));

            // NARROWING-ONLY LAW (default ceiling = target): role exists but is not bobby's
            Assertions.assertThrows(AnalysisException.class, () ->
                    new SuUserCommand(new UserIdentity("bobby", "%"),
                            Collections.singletonList("r_ungranted"), null).run(ctx, null));

            // legal switch
            new SuUserCommand(new UserIdentity("bobby", "%"),
                    Collections.singletonList("r_bobby"), "wg_probe").run(ctx, null);
            Assertions.assertEquals("bobby", ctx.getCurrentUserIdentity().getQualifiedUser());
            Assertions.assertEquals(Collections.singleton("r_bobby"), ctx.getSessionRoleOverride());
            Assertions.assertEquals("svc", ctx.getAuthenticatedIdentity().getQualifiedUser());
            Assertions.assertEquals("wg_probe", ctx.getSessionVariable().getWorkloadGroup());

            // (c) re-SU refused in a switched session
            Assertions.assertThrows(AnalysisException.class, () ->
                    new SuUserCommand(new UserIdentity("svc", "%"),
                            Collections.singletonList("r_svc_only"), null).run(ctx, null));

            // reset reverts to the AUTHENTICATED identity, never widens the target
            ctx.revertSessionNarrowing();
            Assertions.assertEquals("svc", ctx.getCurrentUserIdentity().getQualifiedUser());
            Assertions.assertNull(ctx.getSessionRoleOverride());

            // the ceiling is the TARGET's grants: a role the service holds but the target does not is refused
            Assertions.assertThrows(AnalysisException.class, () ->
                    new SuUserCommand(new UserIdentity("bobby", "%"),
                            Collections.singletonList("r_svc_only"), null).run(ctx, null));
            Assertions.assertNull(ctx.getSessionRoleOverride());
        } finally {
            connectContext.setThreadLocalInfo();
        }
    }

    @Test
    public void testNarrowedSessionKeepsPersonsWorkloadGroupUsage() throws Exception {
        addUser("wg_person", true);
        createRole("space_wg");
        createRole("space_wg_lane");
        grantPriv("GRANT SELECT_PRIV ON internal.test.* TO ROLE 'space_wg';");
        grantRole("GRANT 'space_wg','space_wg_lane' TO 'wg_person'@'%'");
        grantPriv("GRANT SELECT_PRIV ON internal.perso.* TO 'wg_person'@'%';");
        createWorkloadGroup("wg_person_lane");
        createWorkloadGroup("wg_via_role");
        createWorkloadGroup("wg_nobody");
        // the login shape: USAGE granted DIRECTLY to the account (its default role), not via a role
        grantWorkloadGroupUsage("GRANT USAGE_PRIV ON WORKLOAD GROUP 'wg_person_lane' TO 'wg_person'@'%';");
        // a group reachable only through a role the person holds
        grantWorkloadGroupUsage("GRANT USAGE_PRIV ON WORKLOAD GROUP 'wg_via_role' TO ROLE 'space_wg_lane';");

        UserIdentity person = ident("wg_person");
        ConnectContext ctx = new ConnectContext();
        ctx.setCurrentUserIdentity(person);
        ctx.setThreadLocalInfo();
        try {
            // the person's own session
            Assertions.assertTrue(canUseWorkloadGroup(person, "wg_person_lane"));
            Assertions.assertTrue(canUseWorkloadGroup(person, "wg_via_role"));
            Assertions.assertFalse(canUseWorkloadGroup(person, "wg_nobody"));

            ctx.setSessionRoleOverride(Collections.singleton("space_wg"));
            // data narrowing is intact: personal grant gone, requested role live
            Assertions.assertFalse(canSelectDb(person, "perso"));
            Assertions.assertTrue(canSelectDb(person, "test"));
            // (g) the direct USAGE survives narrowing — the person's lane follows the person
            Assertions.assertTrue(canUseWorkloadGroup(person, "wg_person_lane"));
            // ...and so does role-carried USAGE, even though that role was not requested
            Assertions.assertTrue(canUseWorkloadGroup(person, "wg_via_role"));
            // never wider than the person's own session
            Assertions.assertFalse(canUseWorkloadGroup(person, "wg_nobody"));

            // the widening is scoped to the session's OWN identity: another identity's check is untouched
            Assertions.assertFalse(canUseWorkloadGroup(ident("bystander_wg"), "wg_person_lane"));
        } finally {
            ctx.setSessionRoleOverride(null);
            connectContext.setThreadLocalInfo();
        }
    }

    @Test
    public void testNarrowedSessionPreservesInformationSchemaButDropsDirectGrants() throws Exception {
        addUser("iuser", true);
        createRole("ispace");
        grantPriv("GRANT SELECT_PRIV ON internal.test.* TO ROLE 'ispace';");
        grantRole("GRANT 'ispace' TO 'iuser'@'%'");
        // a personal (default-role) grant on another db + the implicit information_schema read
        grantPriv("GRANT SELECT_PRIV ON internal.perso.* TO 'iuser'@'%';");

        UserIdentity iuser = ident("iuser");
        ConnectContext ctx = new ConnectContext();
        ctx.setCurrentUserIdentity(iuser);
        ctx.setThreadLocalInfo();
        try {
            // un-narrowed: information_schema readable (default role), personal + role grants live
            Assertions.assertTrue(canSelectInfoSchema(iuser));
            Assertions.assertTrue(canSelectDb(iuser, "perso"));

            ctx.setSessionRoleOverride(Collections.singleton("ispace"));
            // narrowed: the requested role's grant stays, the DIRECT/default-role grant is dropped...
            Assertions.assertTrue(canSelectDb(iuser, "test"));
            Assertions.assertFalse(canSelectDb(iuser, "perso"));
            // ...but the implicit information_schema read IS PRESERVED (the narrowing baseline role),
            // so a narrowed session can still do metadata/client operations.
            Assertions.assertTrue(canSelectInfoSchema(iuser));

            ctx.setSessionRoleOverride(null);
            Assertions.assertTrue(canSelectDb(iuser, "perso"));
        } finally {
            connectContext.setThreadLocalInfo();
        }
    }

    @Test
    public void testParserRoundTrip() {
        Object plan = new NereidsParser().parseSingle(
                "SU 'alice'@'%' WITH ROLES ('space_a', 'r2') WORKLOAD GROUP 'wg_space_5'");
        Assertions.assertTrue(plan instanceof SuUserCommand);
        SuUserCommand cmd = (SuUserCommand) plan;
        Assertions.assertEquals(2, cmd.getRoles().size());
        Assertions.assertEquals("wg_space_5", cmd.getWorkloadGroup());

        Object plain = new NereidsParser().parseSingle("SU 'alice' WITH ROLES ('space_a')");
        Assertions.assertTrue(plain instanceof SuUserCommand);
        Assertions.assertNull(((SuUserCommand) plain).getWorkloadGroup());

        // `su` stays usable as an identifier (nonReserved)
        Object select = new NereidsParser().parseSingle("SELECT su FROM t1");
        Assertions.assertNotNull(select);
    }

    // SU narrowing: a BE->FE metadata RPC (getDbNames/getTableNames/listTableStatus/describeTables)
    // runs on a handler thread with NO ConnectContext. Auth.setRpcSessionNarrowing lets the handler
    // apply the calling session's narrowed role subset there, so information_schema name visibility
    // matches the session instead of resolving the target's FULL roles (the pre-fix leak).
    @Test
    public void testOmittedWorkloadGroupClauseClearsSwitchersLane() throws Exception {
        addUser("lane_svc", true);
        addUser("lane_person", true);
        createRole("lane_role");
        grantRole("GRANT 'lane_role' TO 'lane_person'@'%'");
        grantPriv("GRANT PROXY_PRIV ON *.*.* TO 'lane_svc'@'%';");

        ConnectContext ctx = new ConnectContext();
        ctx.setCurrentUserIdentity(ident("lane_svc"));
        // the switcher's own session runs in a lane of its own
        ctx.getSessionVariable().setWorkloadGroup("wg_switcher_lane");
        ctx.setThreadLocalInfo();
        try {
            new SuUserCommand(new UserIdentity("lane_person", "%"),
                    Collections.singletonList("lane_role"), null).run(ctx, null);
            // no WORKLOAD GROUP clause: the switcher's lane is dropped, so the per-query
            // resolution falls through to the target's default_workload_group
            Assertions.assertEquals("", ctx.getSessionVariable().getWorkloadGroup());

            ctx.revertSessionNarrowing();
            ctx.getSessionVariable().setWorkloadGroup("wg_switcher_lane");
            new SuUserCommand(new UserIdentity("lane_person", "%"),
                    Collections.singletonList("lane_role"), "wg_named").run(ctx, null);
            // an explicit clause places the session exactly there
            Assertions.assertEquals("wg_named", ctx.getSessionVariable().getWorkloadGroup());
        } finally {
            connectContext.setThreadLocalInfo();
        }
    }

    @Test
    public void testRpcSessionNarrowingAppliesOnMetadataRpcThread() throws Exception {
        addUser("rpcuser", true);
        createRole("rpc_space");
        grantPriv("GRANT SELECT_PRIV ON internal.test.* TO ROLE 'rpc_space';");
        grantRole("GRANT 'rpc_space' TO 'rpcuser'@'%'");
        // a personal (default-role) grant on another db, which the narrowing must DROP
        grantPriv("GRANT SELECT_PRIV ON internal.perso.* TO 'rpcuser'@'%';");
        UserIdentity rpcuser = ident("rpcuser");
        try {
            // no narrowing installed -> full roles resolved (the pre-fix behavior/leak):
            // both the personal grant and the role grant are visible.
            Assertions.assertTrue(canSelectDb(rpcuser, "perso"));
            Assertions.assertTrue(canSelectDb(rpcuser, "test"));

            // install exactly what the metadata RPC carries in current_roles
            Auth.setRpcSessionNarrowing(rpcuser, Collections.singleton("rpc_space"));
            Assertions.assertFalse(canSelectDb(rpcuser, "perso")); // personal grant DROPPED
            Assertions.assertTrue(canSelectDb(rpcuser, "test"));   // requested role KEPT
            Assertions.assertTrue(canSelectInfoSchema(rpcuser));    // info_schema baseline preserved
        } finally {
            Auth.clearRpcSessionNarrowing();
        }
        // cleared -> full roles restored (no leak of the narrowing to later requests on this thread)
        Assertions.assertTrue(canSelectDb(rpcuser, "perso"));
    }

    /**
     * PROXY_PRIV is a lesser privilege than ADMIN_PRIV: the built-in accounts are never a target, the
     * built-in administrative roles and the per-user default role are never requested, and a role that
     * confers a global ADMIN_PRIV / NODE_PRIV / GRANT_PRIV is refused unless the switching account
     * already holds that bit itself.
     */
    @Test
    public void testSwitchNeverClimbsTheAdministrativeLadder() throws Exception {
        addUser("ladder_person", true);
        addUser("ladder_admin_holder", true);
        createRole("ladder_plain");
        createRole("ladder_ops_admin");
        createRole("ladder_granter");
        grantRole("GRANT 'ladder_plain','ladder_ops_admin','ladder_granter' TO 'ladder_person'@'%'");
        grantRole("GRANT 'admin' TO 'ladder_admin_holder'@'%'");
        grantPriv("GRANT ADMIN_PRIV ON *.*.* TO ROLE 'ladder_ops_admin';");
        grantPriv("GRANT GRANT_PRIV ON *.*.* TO ROLE 'ladder_granter';");
        UserIdentity person = new UserIdentity("ladder_person", "%");

        ConnectContext ctx = proxySession("ladder_svc");
        try {
            // the built-in accounts are never a target, whatever role is named
            assertSwitchRefused(ctx, new UserIdentity("admin", "%"), "admin");
            assertSwitchRefused(ctx, new UserIdentity("root", "%"), "operator");
            // the built-in administrative roles and the default role are never requested, even when
            // the target holds them
            assertSwitchRefused(ctx, new UserIdentity("ladder_admin_holder", "%"), "admin");
            assertSwitchRefused(ctx, person, "operator");
            assertSwitchRefused(ctx, person, "default_role_rbac_ladder_person@%");
            // a granted role that confers a global administrative bit the switcher does not hold
            assertSwitchRefused(ctx, person, "ladder_ops_admin");
            assertSwitchRefused(ctx, person, "ladder_granter");
            // an identity that does not analyze never reaches the switch
            assertSwitchRefused(ctx, new UserIdentity("bad user", "%"), "ladder_plain");
            // the plain role is what PROXY_PRIV buys
            new SuUserCommand(person, Collections.singletonList("ladder_plain"), null).run(ctx, null);
            Assertions.assertEquals("ladder_person", ctx.getQualifiedUser());
            Assertions.assertFalse(Env.getCurrentEnv().getAccessManager().checkGlobalPriv(ctx, PrivPredicate.ADMIN));
            Assertions.assertFalse(Env.getCurrentEnv().getAccessManager().checkGlobalPriv(ctx, PrivPredicate.GRANT));
        } finally {
            connectContext.setThreadLocalInfo();
        }

        // an administrator already holds every bit: narrowing a person to an administrative role is
        // no escalation for it
        ConnectContext admin = new ConnectContext();
        admin.setCurrentUserIdentity(ident("root"));
        admin.setThreadLocalInfo();
        try {
            new SuUserCommand(person, Collections.singletonList("ladder_ops_admin"), null).run(admin, null);
            Assertions.assertEquals("ladder_person", admin.getQualifiedUser());
        } finally {
            connectContext.setThreadLocalInfo();
        }
    }

    /**
     * After the switch the current identity IS the target, but the switcher is not the person: the
     * "self" exemptions of SET PASSWORD and SET PROPERTY are closed under the switch, so a credential
     * or account-default change needs the GRANT / ADMIN privilege of the narrowed set.
     */
    @Test
    public void testSelfBranchesAreClosedUnderTheSwitch() throws Exception {
        addUser("self_person", true);
        createRole("self_role");
        grantRole("GRANT 'self_role' TO 'self_person'@'%'");
        UserIdentity person = new UserIdentity("self_person", "%");

        // the person's own session keeps both self branches
        ConnectContext own = new ConnectContext();
        own.setCurrentUserIdentity(ident("self_person"));
        own.setThreadLocalInfo();
        try {
            new SetPassVarOp(null, new PassVar("", true)).validate(own);
            new SetPassVarOp(new UserIdentity("self_person", "%"), new PassVar("", true)).validate(own);
            new SetUserPropertyVarOp("self_person", "default_init_catalog", "internal").validate(own);
        } finally {
            connectContext.setThreadLocalInfo();
        }

        ConnectContext ctx = proxySession("self_svc");
        try {
            new SuUserCommand(person, Collections.singletonList("self_role"), null).run(ctx, null);
            Assertions.assertEquals("self_person", ctx.getQualifiedUser());
            Assertions.assertThrows(AnalysisException.class, () ->
                    new SetPassVarOp(null, new PassVar("", true)).validate(ctx));
            Assertions.assertThrows(AnalysisException.class, () ->
                    new SetPassVarOp(new UserIdentity("self_person", "%"), new PassVar("", true)).validate(ctx));
            Assertions.assertThrows(AnalysisException.class, () ->
                    new SetUserPropertyVarOp("self_person", "default_init_catalog", "internal").validate(ctx));
        } finally {
            connectContext.setThreadLocalInfo();
        }
    }

    /**
     * The narrowed set is a live intersection with the target's grants, not a snapshot taken at the
     * switch: a role revoked from the target afterwards (or dropped and re-created under its name,
     * or every role after DROP USER) drops out of the open narrowed session on the next check,
     * exactly as it would for the person's own session. SHOW GRANTS lists that same set, and never
     * the synthetic baseline role.
     */
    @Test
    public void testCeilingIsReEvaluatedOnEveryCheck() throws Exception {
        addUser("ceil_person", true);
        addUser("ceil_gone", true);
        createRole("ceil_role");
        createRole("ceil_gone_role");
        grantPriv("GRANT SELECT_PRIV ON internal.test.* TO ROLE 'ceil_role';");
        grantPriv("GRANT SELECT_PRIV ON internal.test.* TO ROLE 'ceil_gone_role';");
        grantRole("GRANT 'ceil_role' TO 'ceil_person'@'%'");
        grantRole("GRANT 'ceil_gone_role' TO 'ceil_gone'@'%'");
        UserIdentity person = ident("ceil_person");
        UserIdentity gone = ident("ceil_gone");

        ConnectContext ctx = proxySession("ceil_svc");
        try {
            new SuUserCommand(new UserIdentity("ceil_person", "%"),
                    Collections.singletonList("ceil_role"), null).run(ctx, null);
            Assertions.assertTrue(canSelectDb(person, "test"));
            Assertions.assertEquals("ceil_role", shownRoles(person));

            // a REVOKE from the target is honoured by the open narrowed session at once
            runAsAdmin("REVOKE 'ceil_role' FROM 'ceil_person'@'%'");
            Assertions.assertFalse(canSelectDb(person, "test"));
            // the information_schema/mysql baseline stays, and is not listed as a role
            Assertions.assertTrue(canSelectInfoSchema(person));
            Assertions.assertEquals("", shownRoles(person));

            // DROP ROLE + CREATE ROLE under the same name is not a grant to the target
            runAsAdmin("DROP ROLE ceil_role");
            runAsAdmin("CREATE ROLE ceil_role");
            runAsAdmin("GRANT SELECT_PRIV ON internal.test.* TO ROLE 'ceil_role'");
            Assertions.assertFalse(canSelectDb(person, "test"));
            // granting it to the target again is
            runAsAdmin("GRANT 'ceil_role' TO 'ceil_person'@'%'");
            Assertions.assertTrue(canSelectDb(person, "test"));
            Assertions.assertEquals("ceil_role", shownRoles(person));
        } finally {
            connectContext.setThreadLocalInfo();
        }

        ConnectContext ctx2 = proxySession("ceil_svc2");
        try {
            new SuUserCommand(new UserIdentity("ceil_gone", "%"),
                    Collections.singletonList("ceil_gone_role"), null).run(ctx2, null);
            Assertions.assertTrue(canSelectDb(gone, "test"));
            // a dropped target holds nothing: the session keeps only the metadata baseline
            runAsAdmin("DROP USER 'ceil_gone'@'%'");
            Assertions.assertFalse(canSelectDb(gone, "test"));
            Assertions.assertTrue(canSelectInfoSchema(gone));
        } finally {
            connectContext.setThreadLocalInfo();
        }
    }

    /**
     * The roles column of SHOW GRANTS. A session that is not narrowed lists the account's stored role
     * grants as the stored set iterates them, which is the order of a hash set: the expected string is
     * taken from the stored set, never written down. A narrowed session lists only its narrowed roles.
     */
    @Test
    public void testShowGrantsListsStoredRolesInStoredOrderUnlessNarrowed() throws Exception {
        addUser("order_person", true);
        createRole("order_north");
        createRole("order_south");
        createRole("order_elm");
        grantRole("GRANT 'order_north','order_south','order_elm' TO 'order_person'@'%'");
        UserIdentity person = ident("order_person");
        UserRoleManager userRoleManager = Deencapsulation.getField(Env.getCurrentEnv().getAuth(), "userRoleManager");

        ConnectContext ctx = new ConnectContext();
        ctx.setCurrentUserIdentity(person);
        ctx.setThreadLocalInfo();
        try {
            String stored = String.join(",", userRoleManager.getRolesByUser(person,
                    ctx.getSessionVariable().showUserDefaultRole));
            Assertions.assertEquals(Sets.newHashSet("order_north", "order_south", "order_elm"),
                    Sets.newHashSet(stored.split(",")));
            Assertions.assertEquals(stored, shownRoles(person));

            ctx.setSessionRoleOverride(Sets.newHashSet("order_north", "order_elm"));
            Assertions.assertEquals(Sets.newHashSet("order_north", "order_elm"),
                    Sets.newHashSet(shownRoles(person).split(",")));

            ctx.setSessionRoleOverride(null);
            Assertions.assertEquals(stored, shownRoles(person));
        } finally {
            ctx.setSessionRoleOverride(null);
            connectContext.setThreadLocalInfo();
        }
    }

    @Test
    public void testSyntheticBaselineRoleCannotBeNamed() {
        // the default-role prefix keeps it out of CREATE ROLE, out of row-policy binding (which
        // validates the role) and out of every role listing
        Assertions.assertTrue(Auth.SU_NARROWING_BASELINE_ROLE.startsWith(RoleManager.DEFAULT_ROLE_PREFIX));
        Assertions.assertThrows(Exception.class, () -> runAsAdmin("CREATE ROLE " + Auth.SU_NARROWING_BASELINE_ROLE));
        Assertions.assertFalse(Env.getCurrentEnv().getAuth().doesRoleExist(Auth.SU_NARROWING_BASELINE_ROLE));
    }

    /**
     * The authorization-SPI role bridge (what a ranger-hive or third-party source is told when it asks
     * who holds which roles) resolves through the same choke point as the built-in checks: a narrowed
     * session's override, and the narrowing a BE->FE RPC carries, are what it answers when it is asked
     * about the narrowed identity (a check of that session is not put to such a source at all); the
     * per-user default role and the synthetic baseline never are.
     */
    @Test
    public void testAuthorizationSpiRoleBridgeIsNarrowed() throws Exception {
        addUser("spi_person", true);
        createRole("spi_tenant_a");
        createRole("spi_tenant_b");
        grantRole("GRANT 'spi_tenant_a','spi_tenant_b' TO 'spi_person'@'%'");
        UserIdentity person = ident("spi_person");
        EngineAuthorizationContext bridge = new EngineAuthorizationContext(
                Env.getCurrentEnv().getAccessManager(), Env.getCurrentEnv().getAuth());

        ConnectContext ctx = new ConnectContext();
        ctx.setCurrentUserIdentity(person);
        ctx.setThreadLocalInfo();
        try {
            Assertions.assertEquals(Sets.newHashSet("spi_tenant_a", "spi_tenant_b"),
                    bridge.rolesOf(AccessTranslation.subjectOf(person)));
            ctx.setSessionRoleOverride(Collections.singleton("spi_tenant_a"));
            Assertions.assertEquals(Collections.singleton("spi_tenant_a"),
                    bridge.rolesOf(AccessTranslation.subjectOf(person)));
            // another identity's roles are untouched by this session's narrowing
            Assertions.assertTrue(bridge.rolesOf(AccessTranslation.subjectOf(ident("bystander"))).isEmpty());
        } finally {
            connectContext.setThreadLocalInfo();
        }

        // the narrowing a metadata RPC carries (no ConnectContext on the handler thread)
        Auth.setRpcSessionNarrowing(person, Collections.singleton("spi_tenant_b"));
        try {
            Assertions.assertEquals(Collections.singleton("spi_tenant_b"),
                    bridge.rolesOf(AccessTranslation.subjectOf(person)));
        } finally {
            Auth.clearRpcSessionNarrowing();
        }
        Assertions.assertEquals(Sets.newHashSet("spi_tenant_a", "spi_tenant_b"),
                bridge.rolesOf(AccessTranslation.subjectOf(person)));
    }

    /**
     * What an authorization plugin is told a session's roles are. For an ordinary session: the account's
     * stored roles and the session roles its login was granted, never a role it holds only through LDAP.
     * For a session-narrowed (SU) session: a check routed to the plugin is refused without asking it, and the
     * role bridge, asked directly, answers the narrowed roles the target holds through its stored grants,
     * none of the switcher's session roles and no LDAP-only role, although the built-in checks count a
     * narrowed LDAP role. Reverting the switch gives the switcher back its own answer.
     */
    @Test
    public void testPluginIsToldOnlyTheNarrowedStoredRoles() throws Exception {
        addUser("plug_person", true);
        createRole("plug_a");
        createRole("plug_b");
        createRole("plug_ldap");
        createRole("plug_mapped");
        grantRole("GRANT 'plug_a','plug_b' TO 'plug_person'@'%'");
        UserIdentity person = ident("plug_person");
        Auth auth = Env.getCurrentEnv().getAuth();
        AccessControllerManager manager = new AccessControllerManager(auth);
        EngineAuthorizationContext engine = new EngineAuthorizationContext(manager, auth);
        AtomicReference<Set<String>> told = new AtomicReference<>();
        AuthorizationPlugin plugin = new AuthorizationPlugin() {
            @Override
            public String name() {
                return "role_recorder";
            }

            @Override
            public void checkPrivilege(AuthorizedSubject subject, AuthorizedResource resource,
                    AccessRequirement requirement, AccessContext context) {
                told.set(engine.rolesOf(subject));
            }
        };
        engine.servedBy(plugin);
        Deencapsulation.setField(manager, "defaultAccessController", plugin);
        ConnectContext ctx = proxySession("plug_svc");

        LdapManager originalLdap = auth.getLdapManager();
        String originalType = Config.authentication_type;
        LdapManager ldap = Mockito.mock(LdapManager.class);
        Mockito.when(ldap.getUserRoles("plug_person"))
                .thenReturn(Collections.singleton(auth.getRoleByName("plug_ldap")));
        Config.authentication_type = "ldap";
        Deencapsulation.setField(auth, "ldapManager", ldap);
        try {
            // the person's own session, whose login was granted a session role
            ConnectContext own = new ConnectContext();
            own.setCurrentUserIdentity(person);
            own.setAuthenticatedRoles(Collections.singleton("plug_mapped"));
            own.setThreadLocalInfo();
            Assertions.assertTrue(manager.decide(person, AuthorizedResource.global(), AccessRequirements.SELECT));
            Assertions.assertEquals(Sets.newHashSet("plug_a", "plug_b", "plug_mapped"), told.get());

            // a switcher whose login was granted the same session role narrows the person's session
            ctx.setThreadLocalInfo();
            ctx.setAuthenticatedRoles(Collections.singleton("plug_mapped"));
            new SuUserCommand(new UserIdentity("plug_person", "%"), Lists.newArrayList("plug_a", "plug_ldap"),
                    null).run(ctx, null);
            // the built-in checks count the narrowed LDAP role
            Assertions.assertEquals(Sets.newHashSet("plug_a", "plug_ldap"),
                    auth.getRoleNamesByUserWithLdap(person, false));
            // the plugin is not the built-in model: a check of the narrowed session is refused without
            // asking it, and the role bridge, asked directly, answers the narrowed stored roles
            told.set(null);
            Assertions.assertFalse(manager.decide(person, AuthorizedResource.global(), AccessRequirements.SELECT));
            Assertions.assertNull(told.get());
            Assertions.assertEquals(Collections.singleton("plug_a"),
                    engine.rolesOf(AccessTranslation.subjectOf(person)));

            ctx.revertSessionNarrowing();
            Assertions.assertTrue(manager.decide(ident("plug_svc"), AuthorizedResource.global(),
                    AccessRequirements.SELECT));
            Assertions.assertEquals(Collections.singleton("plug_mapped"), told.get());
        } finally {
            Config.authentication_type = originalType;
            Deencapsulation.setField(auth, "ldapManager", originalLdap);
            connectContext.setThreadLocalInfo();
        }
    }

    /**
     * A context made for an internal query of a narrowed session runs under the same narrowing. SHOW CHARSET
     * evaluates its WHERE clause through such a context: a subquery there is refused a table outside the
     * narrowed set and is not refused one inside it.
     */
    @Test
    public void testInternalQueryContextOfANarrowedSessionIsNarrowed() throws Exception {
        createTable("create table test.su_charset_t (k int) distributed by hash(k) buckets 1 "
                + "properties('replication_num' = '1')");
        createTable("create table perso.su_charset_t (k int) distributed by hash(k) buckets 1 "
                + "properties('replication_num' = '1')");
        addUser("charset_person", true);
        createRole("charset_role");
        grantPriv("GRANT SELECT_PRIV ON internal.test.* TO ROLE 'charset_role';");
        grantRole("GRANT 'charset_role' TO 'charset_person'@'%'");
        // a personal (default-role) grant, which the narrowing drops
        grantPriv("GRANT SELECT_PRIV ON internal.perso.* TO 'charset_person'@'%';");
        addUser("charset_svc", true);
        grantPriv("GRANT PROXY_PRIV ON *.*.* TO 'charset_svc'@'%';");

        ConnectContext ctx = createCtx(ident("charset_svc"), "127.0.0.1");
        try {
            new SuUserCommand(new UserIdentity("charset_person", "%"),
                    Collections.singletonList("charset_role"), null).run(ctx, null);

            ConnectContext child = ctx.createInternalQueryContext();
            Assertions.assertTrue(child.isSessionRoleNarrowed());
            Assertions.assertEquals(Collections.singleton("charset_role"), child.getSessionRoleOverride());
            Assertions.assertEquals("charset_svc", child.getAuthenticatedIdentity().getQualifiedUser());

            // inside the narrowed set: not refused (the predicate is false either way)
            try {
                Assertions.assertTrue(showCharsetWhere(ctx,
                        "EXISTS (SELECT k FROM test.su_charset_t WHERE FALSE)").isEmpty());
            } catch (Exception e) {
                Assertions.assertFalse(String.valueOf(e.getMessage()).contains("denied"), e.getMessage());
            }
            // outside it: refused
            RuntimeException refused = Assertions.assertThrows(RuntimeException.class, () -> showCharsetWhere(ctx,
                    "EXISTS (SELECT k FROM perso.su_charset_t WHERE FALSE)"));
            Assertions.assertTrue(refused.getMessage().contains("denied"), refused.getMessage());
            Assertions.assertSame(ctx, ConnectContext.get());
        } finally {
            connectContext.setThreadLocalInfo();
        }
    }

    private static List<List<String>> showCharsetWhere(ConnectContext ctx, String predicate) throws Exception {
        String sql = "SHOW CHARSET WHERE " + predicate;
        ShowCharsetCommand command = (ShowCharsetCommand) new NereidsParser().parseSingle(sql);
        return command.doRun(ctx, new StmtExecutor(ctx, sql)).getResultRows();
    }

    /**
     * The placement widening answers "may this session run here?" and nothing else: a direct
     * GRANT_PRIV on a workload group (which lives in the person's default role, outside the
     * narrowed set) lets the person's own session grant the group to others, but never the narrowed
     * session -- GRANT/REVOKE ... ON WORKLOAD GROUP stays on the narrowed set. Both legs of the
     * answer, the live session and the narrowing a BE->FE RPC carries, agree.
     */
    @Test
    public void testPlacementWideningNeverReachesTheGrantGate() throws Exception {
        addUser("wg_granter", true);
        addUser("wg_mallory", true);
        createRole("wg_tenant");
        grantRole("GRANT 'wg_tenant' TO 'wg_granter'@'%'");
        createWorkloadGroup("wg_x");
        grantWorkloadGroupUsage("GRANT USAGE_PRIV, GRANT_PRIV ON WORKLOAD GROUP 'wg_x' TO 'wg_granter'@'%';");
        UserIdentity granter = ident("wg_granter");
        PrivPredicate grantGate = PrivPredicate.of(PrivBitSet.of(Privilege.USAGE_PRIV, Privilege.GRANT_PRIV),
                Operator.AND);
        Auth auth = Env.getCurrentEnv().getAuth();

        ConnectContext ctx = new ConnectContext();
        ctx.setCurrentUserIdentity(granter);
        ctx.setThreadLocalInfo();
        try {
            // the person's own session may use the group and grant it
            Assertions.assertTrue(canUseWorkloadGroup(granter, "wg_x"));
            Assertions.assertTrue(auth.checkWorkloadGroupPriv(granter, "wg_x", grantGate));

            ctx.setSessionRoleOverride(Collections.singleton("wg_tenant"));
            // placement follows the person ...
            Assertions.assertTrue(canUseWorkloadGroup(granter, "wg_x"));
            // ... but the GRANT gate stays on the narrowed set: the direct GRANT_PRIV is inert
            Assertions.assertFalse(auth.checkWorkloadGroupPriv(granter, "wg_x", grantGate));
            Assertions.assertThrows(AnalysisException.class, () -> grantWorkloadGroupUsage(
                    "GRANT USAGE_PRIV ON WORKLOAD GROUP 'wg_x' TO 'wg_mallory'@'%';"));
            Assertions.assertFalse(canUseWorkloadGroup(ident("wg_mallory"), "wg_x"));
        } finally {
            connectContext.setThreadLocalInfo();
        }

        // the RPC leg (no ConnectContext on the handler thread) answers the same
        Auth.setRpcSessionNarrowing(granter, Collections.singleton("wg_tenant"));
        try {
            Assertions.assertTrue(canUseWorkloadGroup(granter, "wg_x"));
            Assertions.assertFalse(auth.checkWorkloadGroupPriv(granter, "wg_x", grantGate));
        } finally {
            Auth.clearRpcSessionNarrowing();
        }
    }

    /**
     * A persisted job re-plans its read later, on a job thread, under the stored identity alone,
     * where the session's narrowing cannot follow: a narrowed session mints none (EXPORT, CREATE JOB
     * in both forms), and a routine load's KEY references are authorized at creation under the live
     * session. A child context built for a task thread inherits the narrowing with the identity.
     */
    @Test
    public void testNarrowedSessionMintsNoPersistedExecutor() throws Exception {
        createTable("create table test.su_job_t (k int) distributed by hash(k) buckets 1 "
                + "properties('replication_num' = '1')");
        addUser("job_person", true);
        createRole("job_role");
        grantPriv("GRANT SELECT_PRIV, LOAD_PRIV ON internal.test.* TO ROLE 'job_role';");
        grantRole("GRANT 'job_role' TO 'job_person'@'%'");
        grantPriv("GRANT SELECT_PRIV ON internal.perso.* TO 'job_person'@'%';");
        UserIdentity person = ident("job_person");

        ConnectContext ctx = proxySession("job_svc");
        try {
            new SuUserCommand(new UserIdentity("job_person", "%"),
                    Collections.singletonList("job_role"), null).run(ctx, null);
            ctx.setDatabase("test");

            LogicalPlan export = new NereidsParser().parseSingle(
                    "EXPORT TABLE test.su_job_t TO \"file:///tmp/su_job/\"");
            Assertions.assertTrue(export instanceof ExportCommand);
            AnalysisException refused = Assertions.assertThrows(AnalysisException.class,
                    () -> ((ExportCommand) export).run(ctx, null));
            Assertions.assertTrue(refused.getMessage().contains("session-narrowed"), refused.getMessage());

            for (String sql : new String[] {
                    "CREATE JOB su_job_s ON SCHEDULE EVERY 1 DAY DO INSERT INTO test.su_job_t"
                            + " SELECT * FROM test.su_job_t",
                    "CREATE JOB su_job_f ON STREAMING DO INSERT INTO test.su_job_t"
                            + " SELECT * FROM S3(\"uri\" = \"s3://bucket/x.csv\", \"format\" = \"csv\")"}) {
                LogicalPlan job = new NereidsParser().parseSingle(sql);
                Assertions.assertTrue(job instanceof CreateJobCommand, sql);
                AnalysisException jobRefused = Assertions.assertThrows(AnalysisException.class,
                        () -> ((CreateJobCommand) job).run(ctx, null));
                Assertions.assertTrue(jobRefused.getMessage().contains("session-narrowed"), jobRefused.getMessage());
            }

            // the KEY reference of a routine-load column mapping is authorized at creation, as the
            // narrowed session: SHOW on perso lives only in the excluded direct grant
            Expression mapping = new NereidsParser().parseExpression("aes_decrypt(c1, KEY perso.k)");
            Assertions.assertThrows(AnalysisException.class,
                    () -> CreateRoutineLoadInfo.checkEncryptKeyRefs(mapping, ctx));
            CreateRoutineLoadInfo.checkEncryptKeyRefs(
                    new NereidsParser().parseExpression("aes_decrypt(c1, KEY test.k)"), ctx);

            // a child context of the narrowed session (a task thread) denies what the session denies
            ConnectContext child = new ConnectContext();
            child.inheritIdentityFrom(ctx);
            child.setThreadLocalInfo();
            try {
                Assertions.assertEquals("job_svc", child.getAuthenticatedIdentity().getQualifiedUser());
                Assertions.assertTrue(canSelectDb(person, "test"));
                Assertions.assertFalse(canSelectDb(person, "perso"));
            } finally {
                ctx.setThreadLocalInfo();
            }
        } finally {
            connectContext.setThreadLocalInfo();
        }
    }

    /**
     * The session variables a REFRESH MATERIALIZED VIEW hint overrides are authorized as the session: USAGE on
     * an AI resource that the person holds through a direct grant does not reach the hint of a narrowed session.
     */
    @Test
    public void testRefreshHintsAreAuthorizedAsTheNarrowedSession() throws Exception {
        addUser("mv_person", true);
        createRole("mv_role");
        createRole("mv_ai_role");
        grantRole("GRANT 'mv_role','mv_ai_role' TO 'mv_person'@'%'");
        runAsAdmin("GRANT USAGE_PRIV ON RESOURCE 'su_ai_direct' TO 'mv_person'@'%'");
        runAsAdmin("GRANT USAGE_PRIV ON RESOURCE 'su_ai_role' TO ROLE 'mv_ai_role'");
        Map<String, String> direct = Collections.singletonMap(SessionVariable.DEFAULT_AI_RESOURCE, "su_ai_direct");
        Map<String, String> throughRole = Collections.singletonMap(SessionVariable.DEFAULT_AI_RESOURCE, "su_ai_role");

        ConnectContext ctx = new ConnectContext();
        ctx.setEnv(Env.getCurrentEnv());
        ctx.setCurrentUserIdentity(ident("mv_person"));
        ctx.setThreadLocalInfo();
        try {
            MTMVPlanUtil.validateRefreshSessionVariables(ctx, direct);
            MTMVPlanUtil.validateRefreshSessionVariables(ctx, throughRole);

            ctx.setSessionRoleOverride(Collections.singleton("mv_ai_role"));
            MTMVPlanUtil.validateRefreshSessionVariables(ctx, throughRole);
            Assertions.assertThrows(org.apache.doris.nereids.exceptions.AnalysisException.class,
                    () -> MTMVPlanUtil.validateRefreshSessionVariables(ctx, direct));

            ctx.setSessionRoleOverride(Collections.singleton("mv_role"));
            Assertions.assertThrows(org.apache.doris.nereids.exceptions.AnalysisException.class,
                    () -> MTMVPlanUtil.validateRefreshSessionVariables(ctx, throughRole));
            // the validation ran on a context of its own and left the session on the thread
            Assertions.assertSame(ctx, ConnectContext.get());
        } finally {
            connectContext.setThreadLocalInfo();
        }
    }

    /**
     * The account state a login checks is checked by the switch too: a target locked by ACCOUNT_LOCK
     * (or by failed logins, or with an expired password) cannot be assumed until it is unlocked.
     */
    @Test
    public void testLockedTargetCannotBeAssumed() throws Exception {
        addUser("locked_person", true);
        createRole("locked_role");
        grantRole("GRANT 'locked_role' TO 'locked_person'@'%'");
        UserIdentity person = ident("locked_person");
        PasswordPolicyManager policies = Env.getCurrentEnv().getAuth().getPasswdPolicyManager();

        ConnectContext ctx = proxySession("locked_svc");
        try {
            policies.lockUser(person);
            try {
                AnalysisException refused = Assertions.assertThrows(AnalysisException.class, () ->
                        new SuUserCommand(new UserIdentity("locked_person", "%"),
                                Collections.singletonList("locked_role"), null).run(ctx, null));
                Assertions.assertTrue(refused.getMessage().contains("cannot be assumed"), refused.getMessage());
                Assertions.assertNull(ctx.getAuthenticatedIdentity());
            } finally {
                policies.unlockUser(person);
            }
            new SuUserCommand(new UserIdentity("locked_person", "%"),
                    Collections.singletonList("locked_role"), null).run(ctx, null);
            Assertions.assertEquals("locked_person", ctx.getQualifiedUser());
        } finally {
            connectContext.setThreadLocalInfo();
        }
    }

    /**
     * What the session cached for one identity does not survive the switch or its end: the
     * prepared statements (their plans were authorized under the switcher) go at the switch; the
     * compute group chosen for the current identity goes at the switch and when it is left.
     */
    @Test
    public void testSwitchDropsTheSwitchersPreparedStatementsAndComputeGroup() throws Exception {
        addUser("cache_person", true);
        createRole("cache_role");
        grantRole("GRANT 'cache_role' TO 'cache_person'@'%'");

        ConnectContext ctx = proxySession("cache_svc");
        try {
            ctx.addPreparedStatementContext("stmt_of_switcher", null);
            Map<?, ?> prepared = Deencapsulation.getField(ctx, "preparedStatementContextMap");
            Assertions.assertEquals(1, prepared.size());
            Deencapsulation.setField(ctx, "cloudCluster", "group_of_switcher");

            new SuUserCommand(new UserIdentity("cache_person", "%"),
                    Collections.singletonList("cache_role"), null).run(ctx, null);
            Assertions.assertTrue(prepared.isEmpty());
            Assertions.assertNull(Deencapsulation.getField(ctx, "cloudCluster"));

            // the group the target's statements chose goes when the switch is left, either way
            Deencapsulation.setField(ctx, "cloudCluster", "group_of_target");
            ctx.revertSessionNarrowing();
            Assertions.assertNull(Deencapsulation.getField(ctx, "cloudCluster"));

            new SuUserCommand(new UserIdentity("cache_person", "%"),
                    Collections.singletonList("cache_role"), null).run(ctx, null);
            Deencapsulation.setField(ctx, "cloudCluster", "group_of_target");
            ctx.clearSessionNarrowing();
            Assertions.assertNull(Deencapsulation.getField(ctx, "cloudCluster"));
        } finally {
            connectContext.setThreadLocalInfo();
        }
    }

    /**
     * The row policies a narrowed session runs under, read off the planned filter. The session holds
     * exactly the listed roles: the RESTRICTIVE policy bound to a listed role is planned, the one bound to a
     * role outside the list is not. The policy bound to the target account itself is matched by the
     * account's user name and is planned whatever the list. Both roles grant SELECT on the table, so each
     * narrowing below can read it and plans a filter.
     */
    @Test
    public void testNarrowedSessionPlansTheRowPoliciesOfTheListedRolesAndOfTheAccount() throws Exception {
        createTable("create table test.su_rows_t (k1 int, k2 int) distributed by hash(k1) buckets 1 "
                + "properties('replication_num' = '1')");
        addUser("rows_person", true);
        createRole("rows_limited");
        createRole("rows_reader");
        grantPriv("GRANT SELECT_PRIV ON internal.test.su_rows_t TO ROLE 'rows_limited';");
        grantPriv("GRANT SELECT_PRIV ON internal.test.su_rows_t TO ROLE 'rows_reader';");
        grantRole("GRANT 'rows_limited','rows_reader' TO 'rows_person'@'%'");
        createPolicy("CREATE ROW POLICY su_rows_of_role ON test.su_rows_t AS RESTRICTIVE"
                + " TO ROLE rows_limited USING (k1 = 7031)");
        createPolicy("CREATE ROW POLICY su_rows_of_account ON test.su_rows_t AS RESTRICTIVE"
                + " TO rows_person USING (k2 = 9047)");
        addUser("rows_svc", true);
        grantPriv("GRANT PROXY_PRIV ON *.*.* TO 'rows_svc'@'%';");

        // narrowed to the role the policy is bound to: that policy is planned, and the account's
        String limited = planOfNarrowedRead("rows_svc", "rows_person", "rows_limited");
        Assertions.assertTrue(limited.contains("= 7031"), limited);
        Assertions.assertTrue(limited.contains("= 9047"), limited);

        // narrowed to the other role only: the policy of the role outside the list is not planned, the
        // account's still is
        String reader = planOfNarrowedRead("rows_svc", "rows_person", "rows_reader");
        Assertions.assertFalse(reader.contains("= 7031"), reader);
        Assertions.assertTrue(reader.contains("= 9047"), reader);

        // narrowed to both: the role's policy is planned, and the account's
        String both = planOfNarrowedRead("rows_svc", "rows_person", "rows_limited", "rows_reader");
        Assertions.assertTrue(both.contains("= 7031"), both);
        Assertions.assertTrue(both.contains("= 9047"), both);
    }

    /** The plan of a read of test.su_rows_t by a session of the switcher narrowed to the target and roles. */
    private String planOfNarrowedRead(String switcher, String target, String... roles) throws Exception {
        ConnectContext ctx = createCtx(ident(switcher), "127.0.0.1");
        // the table holds no rows: keep its scan, and with it the planned filter, in the plan
        ctx.getSessionVariable().setDisableNereidsRules("PRUNE_EMPTY_PARTITION");
        try {
            new SuUserCommand(new UserIdentity(target, "%"), Lists.newArrayList(roles), null).run(ctx, null);
            Assertions.assertTrue(ctx.isSessionRoleNarrowed());
            return getSQLPlanOrErrorMsg(ctx, "EXPLAIN SELECT * FROM test.su_rows_t", false);
        } finally {
            connectContext.setThreadLocalInfo();
        }
    }

    /**
     * SU is refused while the instance's checks are decided by a source other than the built-in model, the
     * one that applies the narrowing. The PROXY_PRIV gate is still asked of that source first and decided by
     * it as before: a source that refuses it gives the PROXY_PRIV refusal, a source that grants it gives the
     * refusal of the switch. Under the built-in model the same switch goes through.
     */
    @Test
    public void testSuIsRefusedUnderAnotherInstanceSource() throws Exception {
        addUser("src_person", true);
        createRole("src_role");
        grantRole("GRANT 'src_role' TO 'src_person'@'%'");
        ConnectContext ctx = proxySession("src_svc");
        AccessControllerManager manager = Env.getCurrentEnv().getAccessManager();
        AuthorizationPlugin builtIn = Deencapsulation.getField(manager, "defaultAccessController");
        AtomicReference<AccessRequirement> asked = new AtomicReference<>();
        AtomicBoolean grants = new AtomicBoolean(false);
        AuthorizationPlugin stub = new AuthorizationPlugin() {
            @Override
            public String name() {
                return "stub_instance_source";
            }

            @Override
            public void checkPrivilege(AuthorizedSubject subject, AuthorizedResource resource,
                    AccessRequirement requirement, AccessContext context) throws AccessDeniedException {
                asked.set(requirement);
                if (!grants.get()) {
                    throw AccessDeniedException.of(subject, resource, requirement, name());
                }
            }
        };
        SuUserCommand su = new SuUserCommand(new UserIdentity("src_person", "%"),
                Collections.singletonList("src_role"), null);
        Deencapsulation.setField(manager, "defaultAccessController", stub);
        try {
            Assertions.assertFalse(manager.isInstanceScopeBuiltIn());
            // the source refuses the gate: the PROXY_PRIV refusal, decided by that source as before
            AnalysisException gate = Assertions.assertThrows(AnalysisException.class, () -> su.run(ctx, null));
            Assertions.assertTrue(gate.getMessage().contains("PROXY_PRIV"), gate.getMessage());
            Assertions.assertTrue(asked.get().getActions().contains(AccessAction.PROXY), asked.get().toString());
            // the source grants the gate: the switch itself is refused, and the session is left as it was
            grants.set(true);
            AnalysisException refused = Assertions.assertThrows(AnalysisException.class, () -> su.run(ctx, null));
            Assertions.assertTrue(refused.getMessage().contains("built-in authorization source"),
                    refused.getMessage());
            Assertions.assertNull(ctx.getAuthenticatedIdentity());
            Assertions.assertFalse(ctx.isSessionRoleNarrowed());
        } finally {
            Deencapsulation.setField(manager, "defaultAccessController", builtIn);
        }
        try {
            Assertions.assertTrue(manager.isInstanceScopeBuiltIn());
            su.run(ctx, null);
            Assertions.assertTrue(ctx.isSessionRoleNarrowed());
        } finally {
            connectContext.setThreadLocalInfo();
        }
    }
}
