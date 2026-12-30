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

import org.apache.doris.alter.AlterUserOpType;
import org.apache.doris.analysis.PasswordOptions;
import org.apache.doris.analysis.ResourcePattern;
import org.apache.doris.analysis.ResourceTypeEnum;
import org.apache.doris.analysis.TablePattern;
import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.analysis.WorkloadGroupPattern;
import org.apache.doris.authentication.AuthenticationIntegrationMeta;
import org.apache.doris.authentication.AuthenticationIntegrationMgr;
import org.apache.doris.catalog.DatabaseIf;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.InfoSchemaDb;
import org.apache.doris.catalog.MysqlDb;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.cloud.system.CloudSystemInfoService;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.AuthenticationException;
import org.apache.doris.common.AuthorizationException;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.common.ErrorReport;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.Pair;
import org.apache.doris.common.PatternMatcherException;
import org.apache.doris.common.UserException;
import org.apache.doris.common.io.Writable;
import org.apache.doris.datasource.CatalogIf;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.metric.MetricRepo;
import org.apache.doris.mysql.MysqlPassword;
import org.apache.doris.mysql.authenticate.AuthenticateType;
import org.apache.doris.mysql.authenticate.ldap.LdapManager;
import org.apache.doris.mysql.authenticate.ldap.LdapUserInfo;
import org.apache.doris.nereids.trees.plans.commands.GrantResourcePrivilegeCommand;
import org.apache.doris.nereids.trees.plans.commands.GrantRoleCommand;
import org.apache.doris.nereids.trees.plans.commands.GrantTablePrivilegeCommand;
import org.apache.doris.nereids.trees.plans.commands.RevokeResourcePrivilegeCommand;
import org.apache.doris.nereids.trees.plans.commands.RevokeRoleCommand;
import org.apache.doris.nereids.trees.plans.commands.RevokeTablePrivilegeCommand;
import org.apache.doris.nereids.trees.plans.commands.info.AlterUserInfo;
import org.apache.doris.nereids.trees.plans.commands.info.CreateUserInfo;
import org.apache.doris.nereids.trees.plans.commands.refresh.RefreshLdapCommand;
import org.apache.doris.persist.AlterUserOperationLog;
import org.apache.doris.persist.LdapInfo;
import org.apache.doris.persist.PrivInfo;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.resource.computegroup.ComputeGroup;
import org.apache.doris.resource.workloadgroup.WorkloadGroupMgr;
import org.apache.doris.thrift.TPrivilegeStatus;

import com.google.common.base.Joiner;
import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;

public class Auth implements Writable {
    private static final Logger LOG = LogManager.getLogger(Auth.class);

    // root user's role is operator.
    // each Doris system has only one root user.
    public static final String ROOT_USER = "root";
    public static final String ADMIN_USER = "admin";
    // unknown user does not have any privilege, this is just to be compatible with old version.
    public static final String UNKNOWN_USER = "unknown";
    public static final String DEFAULT_CATALOG = InternalCatalog.INTERNAL_CATALOG_NAME;
    // Placeholder shown in mysql.user for password-derived columns, so no secret material leaks.
    private static final String PASSWORD_MASK = "***";

    // There is no concurrency control logic inside roleManager,userManager,userRoleManage and rpropertyMgr,
    // and it is completely managed by Auth.
    // Therefore, their methods cannot be directly called outside, and should be called indirectly through Auth.
    private RoleManager roleManager = new RoleManager();
    private UserManager userManager = new UserManager();
    private UserRoleManager userRoleManager = new UserRoleManager();
    private UserPropertyMgr propertyMgr = new UserPropertyMgr();

    private volatile LdapInfo ldapInfo = new LdapInfo();

    private LdapManager ldapManager = new LdapManager();

    private PasswordPolicyManager passwdPolicyManager = new PasswordPolicyManager();

    private ReentrantReadWriteLock lock = new ReentrantReadWriteLock();

    private void readLock() {
        lock.readLock().lock();
    }

    private void readUnlock() {
        lock.readLock().unlock();
    }

    private void writeLock() {
        lock.writeLock().lock();
    }

    private void writeUnlock() {
        lock.writeLock().unlock();
    }

    public enum PrivLevel {
        GLOBAL, CATALOG, DATABASE, TABLE, RESOURCE, WORKLOAD_GROUP, CLUSTER, STAGE, STORAGE_VAULT
    }

    public Auth() {
        initUser();
    }

    public LdapInfo getLdapInfo() {
        return ldapInfo;
    }

    public void setLdapInfo(LdapInfo ldapInfo) {
        this.ldapInfo = ldapInfo;
    }

    public LdapManager getLdapManager() {
        return ldapManager;
    }

    public PasswordPolicyManager getPasswdPolicyManager() {
        return passwdPolicyManager;
    }

    public boolean isSecureInitialization() {
        return userManager.isSecureInitialization();
    }

    public void setSecureInitialization() {
        userManager.setSecureInitialization();
    }

    public boolean doesRoleExist(String qualifiedRole) {
        return roleManager.getRole(qualifiedRole) != null;
    }

    public void mergeRolesNoCheckName(List<String> roles, Role savedRole) throws DdlException {
        readLock();
        try {
            for (String roleName : roles) {
                if (doesRoleExist(roleName)) {
                    Role role = roleManager.getRole(roleName);
                    savedRole.mergeNotCheck(role);
                }
            }
        } finally {
            readUnlock();
        }
    }

    public Role getRoleByName(String roleName) {
        return roleManager.getRole(roleName);
    }

    /*
     * check password, if matched, save the userIdentity in matched entry.
     * the following auth checking should use userIdentity saved in currentUser.
     */
    public boolean checkPassword(String remoteUser, String remoteHost, byte[] remotePasswd, byte[] randomString,
            List<UserIdentity> currentUser, AuthenticationProtocol protocol) throws AuthenticationException {
        if (BootstrapAuthPolicy.isRecoveryLogin(remoteUser, remoteHost, protocol, isSecureInitialization())) {
            // in case user forget password.
            if (remoteUser.equals(ROOT_USER)) {
                currentUser.add(UserIdentity.ROOT);
            } else {
                currentUser.add(UserIdentity.ADMIN);
            }
            return false;
        }
        readLock();
        try {
            return userManager.checkPassword(remoteUser, remoteHost, remotePasswd, randomString, currentUser, protocol);
        } finally {
            readUnlock();
        }
    }

    // For unit test only, wrapper of "void checkPlainPassword"
    public boolean checkPlainPasswordForTest(String remoteUser, String remoteHost, String remotePasswd,
            List<UserIdentity> currentUser) {
        try {
            checkPlainPassword(remoteUser, remoteHost, remotePasswd, currentUser);
            return true;
        } catch (AuthenticationException e) {
            return false;
        }
    }

    public boolean requiresCertificateAuth(UserIdentity userIdentity) {
        return userIdentity != null && userIdentity.hasSanRequirement();
    }

    public boolean shouldSkipPasswordVerificationAfterCertAuth(UserIdentity userIdentity) {
        return requiresCertificateAuth(userIdentity) && Config.tls_cert_based_auth_ignore_password
                && !isAuthenticationBound(userIdentity);
    }

    public void checkPlainPassword(String remoteUser, String remoteHost, String remotePasswd,
            List<UserIdentity> currentUser) throws AuthenticationException {
        if (getAuthenticationBinding(remoteUser, remoteHost) != null) {
            throw new AuthenticationException(ErrorCode.ERR_ACCESS_DENIED_ERROR, remoteUser + "@" + remoteHost, "YES");
        }
        // Check the LDAP password when the user exists in the LDAP service.
        if (ldapManager.doesUserExist(remoteUser)) {
            if (!ldapManager.checkUserPasswd(remoteUser, remotePasswd, remoteHost, currentUser)) {
                throw new AuthenticationException(ErrorCode.ERR_ACCESS_DENIED_ERROR, remoteUser + "@" + remoteHost,
                        Strings.isNullOrEmpty(remotePasswd) ? "NO" : "YES");
            }
            if (getAuthenticationBinding(remoteUser, remoteHost) != null) {
                throw new AuthenticationException(ErrorCode.ERR_ACCESS_DENIED_ERROR,
                        remoteUser + "@" + remoteHost, "YES");
            }
            // an LDAP-accepted credential still does not open a Doris account under ACCOUNT_LOCK
            if (currentUser != null && !currentUser.isEmpty()) {
                checkAccountLocked(currentUser.get(0));
            }
        } else {
            checkLocalPlainPassword(remoteUser, remoteHost, remotePasswd, currentUser);
        }
    }

    public void checkLocalPlainPassword(String remoteUser, String remoteHost, String remotePasswd,
            List<UserIdentity> currentUser) throws AuthenticationException {
        readLock();
        try {
            userManager.checkPlainPassword(remoteUser, remoteHost, remotePasswd, currentUser);
        } finally {
            readUnlock();
        }
    }

    /**
     * MySQL-compatible ACCOUNT_LOCK, enforced at authentication for every authenticator: a locked
     * Doris account is refused whichever path (local password, LDAP, integration, plugin) accepted the
     * credential. Not a session check -- sessions already authenticated are untouched.
     */
    public void checkAccountLocked(UserIdentity userIdentity) throws AuthenticationException {
        passwdPolicyManager.checkAccountLocked(userIdentity);
    }

    public void checkPlainPasswordForUserIdentity(UserIdentity userIdentity, String remotePasswd,
            List<UserIdentity> currentUser) throws AuthenticationException {
        readLock();
        try {
            userManager.checkPlainPasswordForUserIdentity(userIdentity, remotePasswd, currentUser);
        } finally {
            readUnlock();
        }
    }

    public boolean checkPasswordForUserIdentity(UserIdentity userIdentity, String remoteHost,
            byte[] remotePasswd, byte[] randomString, List<UserIdentity> currentUser,
            AuthenticationProtocol protocol) throws AuthenticationException {
        readLock();
        try {
            return userManager.checkPasswordForUserIdentity(userIdentity, remoteHost, remotePasswd,
                    randomString, currentUser, protocol);
        } finally {
            readUnlock();
        }
    }

    public boolean checkBootstrapAuthentication(UserIdentity identity, String remoteHost,
            AuthenticationProtocol protocol) throws AuthenticationException {
        if (!identity.isSystemUser()) {
            return false;
        }
        if (BootstrapAuthPolicy.isRecoveryLogin(identity.getQualifiedUser(), remoteHost, protocol,
                isSecureInitialization())) {
            return false;
        }
        readLock();
        try {
            User user = userManager.getUserByUserIdentity(identity);
            // Temporary identities supplied by external authentication have no local password.
            if (user == null) {
                return false;
            }
            return BootstrapAuthPolicy.check(user, isSecureInitialization(), remoteHost, protocol, false);
        } finally {
            readUnlock();
        }
    }

    // SU narrowing: FE-side SU narrowing for BE->FE metadata RPC handler threads, which have NO
    // ConnectContext. The handler installs the calling session's narrowed role NAMES here (keyed by
    // the target identity) around its privilege filter; getRolesByUserWithLdap then narrows exactly
    // as a live SU session would. The handler MUST clear it in a finally (thrift threads are pooled).
    private static final ThreadLocal<Map<UserIdentity, Set<String>>> RPC_SESSION_NARROWING =
            new ThreadLocal<>();

    public static void setRpcSessionNarrowing(UserIdentity user, Set<String> roleNames) {
        Map<UserIdentity, Set<String>> m = Maps.newHashMap();
        m.put(user, roleNames);
        RPC_SESSION_NARROWING.set(m);
    }

    public static void clearRpcSessionNarrowing() {
        RPC_SESSION_NARROWING.remove();
    }

    /**
     * The RPC narrowing installed on this thread, or null when there is none. A handler that hands
     * part of its work to another thread captures it here and installs it there with
     * {@link #installRpcSessionNarrowing}: a ThreadLocal does not follow the work, and a privilege
     * check on the other thread would otherwise resolve the target's full role union.
     */
    public static Map<UserIdentity, Set<String>> captureRpcSessionNarrowing() {
        return RPC_SESSION_NARROWING.get();
    }

    /** Installs a captured narrowing on this thread (none when it is null); clear it in a finally. */
    public static void installRpcSessionNarrowing(Map<UserIdentity, Set<String>> narrowing) {
        if (narrowing == null) {
            RPC_SESSION_NARROWING.remove();
        } else {
            RPC_SESSION_NARROWING.set(narrowing);
        }
    }

    // The SU-narrowed role set of a target identity: the override roles the target STILL holds + the
    // implicit information_schema/mysql read baseline (SU_NARROWING_BASELINE). The ceiling is
    // re-evaluated on every resolution, exactly as a normal session re-reads its grants on every
    // check: a role revoked from the target after the switch (or dropped and re-created under the
    // same name, or every role after DROP USER) drops out of the open narrowed session at once.
    // Shared by the live-session, forwarded and RPC-handler paths.
    private Set<Role> narrowedRoleSet(UserIdentity target, Set<String> overrideRoleNames) {
        Set<String> stillGranted = getGrantedRoleNames(target);
        Set<Role> narrowed = Sets.newHashSet();
        for (String roleName : overrideRoleNames) {
            if (!stillGranted.contains(roleName)) {
                continue;
            }
            Role role = roleManager.getRole(roleName);
            if (role != null) {
                narrowed.add(role);
            }
        }
        narrowed.add(SU_NARROWING_BASELINE);
        return narrowed;
    }

    public Set<Role> getRolesByUserWithLdap(UserIdentity userIdentity) {
        Set<String> narrowing = narrowingOf(userIdentity);
        if (narrowing != null) {
            // SU-narrowed session (live, forwarded, or carried by a BE->FE metadata RPC): the override
            // REPLACES every role source (user grants, LDAP, session roles), so none of them is resolved
            // first. Return the override roles the target still holds + the information_schema/mysql
            // read baseline (see narrowedRoleSet).
            return narrowedRoleSet(userIdentity, narrowing);
        }
        Set<Role> roles = getRolesByUserWithAuthentication(userIdentity);
        if (isLdapAuthEnabled()) {
            Set<Role> ldapRoles = ldapManager.getUserRoles(userIdentity.getQualifiedUser());
            if (!CollectionUtils.isEmpty(ldapRoles)) {
                roles.addAll(ldapRoles);
            }
        }
        return roles;
    }

    private Set<Role> getRolesByUserWithAuthentication(UserIdentity userIdentity) {
        Set<Role> roles = Sets.newHashSet();
        Set<String> roleNames = userRoleManager.getRolesByUser(userIdentity);
        ConnectContext ctx = ConnectContext.get();
        Set<String> sessionRoles = ctx == null
                ? userIdentity.getAuthenticatedRoles() : ctx.getAuthenticatedRolesFor(userIdentity);
        if (!sessionRoles.isEmpty()) {
            roleNames = Sets.newHashSet(roleNames);
            roleNames.addAll(sessionRoles);
        }
        for (String roleName : roleNames) {
            Role role = roleManager.getRole(roleName);
            if (role != null) {
                roles.add(role);
            }
        }
        return roles;
    }

    /**
     * The global privilege bits the named roles confer, union-ed; a name that is not a role
     * contributes nothing. Used by the SU escalation check: a switch may not confer an
     * administrative bit the switching account does not already hold.
     */
    public PrivBitSet getGlobalPrivsOfRoles(Collection<String> roleNames) {
        readLock();
        try {
            PrivBitSet conferred = PrivBitSet.of();
            for (String roleName : roleNames) {
                Role role = roleManager.getRole(roleName);
                if (role != null) {
                    role.getGlobalPrivTable().getPrivs(conferred);
                }
            }
            return conferred;
        } finally {
            readUnlock();
        }
    }

    /**
     * Named memberships for plugins; legacy LDAP's synthetic privilege roles stay inside built-in checks.
     * An SU narrowing in force for this identity replaces every role source here as it does in the
     * built-in checks: the answer is the narrowed roles the account holds through its stored grants.
     */
    public Set<String> getRoleNamesForAuthorization(UserIdentity user) {
        readLock();
        try {
            Set<String> narrowing = narrowingOf(user);
            if (narrowing != null) {
                // the narrowed set the built-in checks resolve, less the roles the account holds only
                // through LDAP, which plugins are never told
                Set<String> names = getRoleNamesByRoles(narrowedRoleSet(user, narrowing), false);
                names.retainAll(userRoleManager.getRolesByUser(user));
                return names;
            }
            return getRoleNamesByRoles(getRolesByUserWithAuthentication(user), false);
        } finally {
            readUnlock();
        }
    }

    /**
     * The role names granted to an identity (user grants + LDAP), ignoring any SU narrowing of the
     * current session. Used for the SU ceiling check and for existence probing.
     */
    public Set<String> getGrantedRoleNames(UserIdentity userIdentity) {
        readLock();
        try {
            Set<String> names = Sets.newHashSet(userRoleManager.getRolesByUser(userIdentity));
            if (isLdapAuthEnabled()) {
                Set<Role> ldapRoles = ldapManager.getUserRoles(userIdentity.getQualifiedUser());
                if (!CollectionUtils.isEmpty(ldapRoles)) {
                    for (Role r : ldapRoles) {
                        names.add(r.getRoleName());
                    }
                }
            }
            return names;
        } finally {
            readUnlock();
        }
    }

    // The implicit information_schema/mysql read grants that RoleManager.createDefaultRole gives
    // every user's default role, isolated into a synthetic role so an SU-narrowed session keeps
    // them (self-filtered by the session's real privileges) without re-including the default role's
    // privilege-bearing direct grants. Its name carries the default-role prefix, so it can be neither
    // CREATEd nor bound by a row policy (both validate the role), and it is hidden from every role
    // listing (getRoleNamesByUserWithLdap). Built once, at class load, from constant inputs: a
    // failure here is a build defect, and the FE must not start without the role.
    public static final String SU_NARROWING_BASELINE_ROLE = RoleManager.DEFAULT_ROLE_PREFIX + "su_narrowing_baseline";
    private static final Role SU_NARROWING_BASELINE = buildNarrowingBaselineRole();

    private static Role buildNarrowingBaselineRole() {
        try {
            List<TablePattern> tablePatterns = Lists.newArrayList();
            TablePattern info = new TablePattern(DEFAULT_CATALOG, InfoSchemaDb.DATABASE_NAME, "*");
            info.analyze();
            tablePatterns.add(info);
            TablePattern mysql = new TablePattern(DEFAULT_CATALOG, MysqlDb.DATABASE_NAME, "*");
            mysql.analyze();
            tablePatterns.add(mysql);
            WorkloadGroupPattern wg = new WorkloadGroupPattern(WorkloadGroupMgr.DEFAULT_GROUP_NAME);
            wg.analyze();
            return new Role(SU_NARROWING_BASELINE_ROLE, tablePatterns,
                    PrivBitSet.of(Privilege.SELECT_PRIV), wg, PrivBitSet.of(Privilege.USAGE_PRIV));
        } catch (AnalysisException e) {
            throw new IllegalStateException("failed to build the SU narrowing baseline role", e);
        }
    }

    /**
     * The SU narrowing in force for this identity on this thread -- the live session's override,
     * or the subset a BE->FE metadata RPC carried -- or null when it is not narrowed. The two
     * legs of every placement answer (this FE's SHOW output, the information_schema scan through
     * the BE) read the same narrowing, so they agree.
     */
    private static Set<String> narrowingOf(UserIdentity userIdentity) {
        Map<UserIdentity, Set<String>> rpcNarrow = RPC_SESSION_NARROWING.get();
        if (rpcNarrow != null && rpcNarrow.containsKey(userIdentity)) {
            return rpcNarrow.get(userIdentity);
        }
        ConnectContext ctx = ConnectContext.get();
        if (ctx != null && userIdentity.equals(ctx.getCurrentUserIdentity()) && ctx.isSessionRoleNarrowed()) {
            return ctx.getSessionRoleOverride();
        }
        return null;
    }

    /**
     * Whether an SU narrowing is in force for this identity on this thread, as {@link #narrowingOf} finds it:
     * the routing in {@link AccessControllerManager} refuses such a check at any source but the built-in model.
     */
    static boolean isSessionNarrowed(UserIdentity userIdentity) {
        return narrowingOf(userIdentity) != null;
    }

    /**
     * PLACEMENT widening: in an SU-narrowed session, the effective identity's own granted roles
     * that the override left out (its default role, where direct grants live, plus explicit and
     * LDAP roles). Placement is not data authority: the narrowed session runs in the person's
     * workload group and compute group, and the person's USAGE on them is typically a direct grant
     * that narrowing would otherwise drop, so the person's lane follows the person. Only the USAGE
     * bit of these roles' workload-group and compute-group grants reaches through
     * ({@link #placementUsageThroughOwnRoles}): never their global privileges, never GRANT_PRIV.
     * GRANT/REVOKE ... ON WORKLOAD GROUP / CLUSTER, the listings of grants (SHOW GRANTS,
     * workload_group_privileges) and every data check stay on the narrowed set. Empty for a
     * session that is not narrowed.
     */
    private Set<Role> placementOnlyRoles(UserIdentity userIdentity) {
        Set<String> override = narrowingOf(userIdentity);
        if (override == null) {
            return Collections.emptySet();
        }
        Set<Role> ownRoles = Sets.newHashSet();
        for (String roleName : getGrantedRoleNames(userIdentity)) {
            if (override.contains(roleName)) {
                continue;
            }
            Role role = roleManager.getRole(roleName);
            if (role != null) {
                ownRoles.add(role);
            }
        }
        return ownRoles;
    }

    /**
     * The one question the placement widening answers: "may this session run here?". Consulted
     * after the narrowed set said no, and only when the predicate is satisfiable by USAGE alone,
     * so an administrative predicate (the GRANT gate's USAGE+GRANT) never reaches it; each own
     * role contributes its workload-group / compute-group grant on the named group and nothing
     * else.
     */
    private boolean placementUsageThroughOwnRoles(UserIdentity currentUser, PrivPredicate wanted,
            Predicate<Role> grantsUsage) {
        if (!Privilege.satisfy(PrivBitSet.of(Privilege.USAGE_PRIV), wanted)) {
            return false;
        }
        for (Role role : placementOnlyRoles(currentUser)) {
            if (grantsUsage.test(role)) {
                return true;
            }
        }
        return false;
    }

    private static boolean grantsWorkloadGroupUsage(Role role, String workloadGroupName) {
        PrivBitSet privs = PrivBitSet.of();
        role.getWorkloadGroupPrivTable().getPrivs(workloadGroupName, privs);
        return privs.containsPrivs(Privilege.USAGE_PRIV);
    }

    private static boolean grantsComputeGroupUsage(Role role, String computeGroupName) {
        PrivBitSet privs = PrivBitSet.of();
        role.getCloudClusterPrivTable().getPrivs(computeGroupName, privs);
        // a grant on the owning virtual compute group covers its members (Role.checkCloudPriv)
        String virtualComputeGroup = ((CloudSystemInfoService) Env.getCurrentSystemInfo())
                .ownedByVirtualComputeGroup(computeGroupName);
        if (virtualComputeGroup != null) {
            role.getCloudClusterPrivTable().getPrivs(virtualComputeGroup, privs);
        }
        // GRANT USAGE_PRIV ON CLUSTER is stored as CLUSTER_USAGE_PRIV (PrivBitSet.convertResourcePrivToCloudPriv)
        return privs.containsPrivs(Privilege.USAGE_PRIV, Privilege.CLUSTER_USAGE_PRIV);
    }

    public Set<String> getRoleNamesByUserWithLdap(UserIdentity user, boolean showUserDefaultRole) {
        return getRoleNamesByRoles(getRolesByUserWithLdap(user), showUserDefaultRole);
    }

    private Set<String> getRoleNamesByRoles(Set<Role> roles, boolean showUserDefaultRole) {
        Set<String> res = Sets.newHashSetWithExpectedSize(roles.size());
        for (Role role : roles) {
            String roleName = role.getRoleName();
            if (roleName.equals(SU_NARROWING_BASELINE_ROLE)) {
                // the synthetic SU baseline is an implementation detail, never a role anybody granted
                continue;
            }
            if (showUserDefaultRole || !roleName.startsWith(RoleManager.DEFAULT_ROLE_PREFIX)) {
                res.add(roleName);
            }
        }
        return res;
    }

    public List<UserIdentity> getUserIdentityForLdap(String remoteUser, String remoteHost) {
        return userManager.getUserIdentityUncheckPasswd(remoteUser, remoteHost);
    }

    public List<UserIdentity> getUserIdentityForExternalAuth(String remoteUser, String remoteHost) {
        return userManager.getUserIdentityUncheckPasswd(remoteUser, remoteHost);
    }

    /** Return only the first host match; a failed match must never fall through to another host. */
    public User getAuthenticationBinding(String remoteUser, String remoteHost) {
        readLock();
        try {
            List<UserIdentity> candidates = userManager.getUserIdentityUncheckPasswd(remoteUser, remoteHost);
            if (candidates.isEmpty()) {
                return null;
            }
            User user = userManager.getAuthenticationUser(userManager.getUserByUserIdentity(candidates.get(0)));
            if (!user.isAuthenticationBound()) {
                return null;
            }
            // Authentication performs external IO after the lock is released. Snapshot the binding.
            User snapshot = new User();
            snapshot.setUserIdentity(user.getDomainUserIdentity());
            snapshot.setAuthenticationBinding(user.getAuthIntegration(), user.getAuthIdentity());
            return snapshot;
        } finally {
            readUnlock();
        }
    }

    public boolean isAuthenticationBound(UserIdentity identity) {
        readLock();
        try {
            User user = userManager.getUserByUserIdentity(identity);
            return user != null && userManager.getAuthenticationUser(user).isAuthenticationBound();
        } finally {
            readUnlock();
        }
    }

    /** Snapshot one exact account and its policy rows before SHOW CREATE renders them. */
    public Pair<User, List<List<String>>> getUserForShowCreate(UserIdentity identity) throws AnalysisException {
        readLock();
        try {
            User user = userManager.getUserByUserIdentity(identity);
            if (user == null || user.isSetByDomainResolver()) {
                throw new AnalysisException(String.format("User: %s does not exist", identity));
            }
            // DDL replaces the stored UserIdentity when TLS requirements change. Copy the
            // mutable User fields while Auth's lock excludes binding, lock and comment updates.
            User snapshot = new User();
            snapshot.setUserIdentity(user.getUserIdentity());
            snapshot.setAuthenticationBinding(user.getAuthIntegration(), user.getAuthIdentity());
            snapshot.setComment(user.getComment());
            return Pair.of(snapshot, passwdPolicyManager.getPolicyInfo(identity));
        } finally {
            readUnlock();
        }
    }

    public List<UserIdentity> getUsersBoundToIntegration(String integrationName) {
        readLock();
        try {
            List<UserIdentity> identities = new ArrayList<>();
            for (List<User> users : userManager.getNameToUsers().values()) {
                for (User user : users) {
                    if (!user.isSetByDomainResolver() && integrationName.equals(user.getAuthIntegration())) {
                        identities.add(user.getUserIdentity());
                    }
                }
            }
            identities.sort(java.util.Comparator.comparing(UserIdentity::toString));
            return identities;
        } finally {
            readUnlock();
        }
    }

    private String normalizeAuthenticationBinding(UserIdentity identity, String integrationName,
            String rawIdentity, PasswordOptions options) throws DdlException {
        if (identity.isRootUser() || ADMIN_USER.equals(identity.getQualifiedUser())) {
            throw new DdlException("Can not bind root or admin to an authentication integration");
        }
        if (options.hasPasswordPolicy()) {
            throw new DdlException("Password policies are not supported for authentication-bound users");
        }
        AuthenticationIntegrationMeta meta = Env.getCurrentEnv().getAuthenticationIntegrationMgr()
                .getAuthenticationIntegration(integrationName);
        if (meta == null) {
            throw new DdlException("Authentication integration " + integrationName + " does not exist");
        }
        try {
            return Env.getCurrentEnv().getAuthenticationIntegrationRuntime().normalizeBoundIdentity(meta, rawIdentity);
        } catch (org.apache.doris.authentication.AuthenticationException e) {
            throw new DdlException(e.getMessage(), e);
        }
    }

    private byte[] newBoundPassword() {
        // No caller receives the generated secret. Older FEs still see a nonempty password hash.
        byte[] secret = new byte[32];
        new java.security.SecureRandom().nextBytes(secret);
        return MysqlPassword.makeScrambledPassword(java.util.Base64.getEncoder().encodeToString(secret));
    }

    public boolean doesUserExist(String remoteUser, String remoteHost) {
        return !userManager.getUserIdentityUncheckPasswd(remoteUser, remoteHost).isEmpty();
    }

    public List<UserIdentity> getCandidateUserIdentities(String remoteUser, String remoteHost) {
        return userManager.getUserIdentityUncheckPasswd(remoteUser, remoteHost);
    }

    // ==== Global ====
    protected boolean checkGlobalPriv(UserIdentity currentUser, PrivPredicate wanted) {
        readLock();
        try {
            Set<Role> roles = getRolesByUserWithLdap(currentUser);
            PrivBitSet savedPrivs = PrivBitSet.of();
            for (Role role : roles) {
                if (role.checkGlobalPriv(wanted, savedPrivs)) {
                    return true;
                }
            }
            return false;
        } finally {
            readUnlock();
        }
    }

    // ==== Catalog ====
    protected boolean checkCtlPriv(UserIdentity currentUser, String ctl, PrivPredicate wanted) {
        if (wanted.getPrivs().containsNodePriv()) {
            if (LOG.isDebugEnabled()) {
                LOG.debug("should not check NODE priv in catalog level. user: {}, catalog: {}",
                        currentUser, ctl);
            }
            return false;
        }
        readLock();
        try {
            Set<Role> roles = getRolesByUserWithLdap(currentUser);
            PrivBitSet savedPrivs = PrivBitSet.of();
            for (Role role : roles) {
                if (role.checkCtlPriv(ctl, wanted, savedPrivs)) {
                    return true;
                }
            }
            return false;
        } finally {
            readUnlock();
        }
    }

    // ==== Database ====
    protected boolean checkDbPriv(UserIdentity currentUser, String ctl, String db, PrivPredicate wanted) {
        if (wanted.getPrivs().containsNodePriv()) {
            if (LOG.isDebugEnabled()) {
                LOG.debug("should not check NODE priv in Database level. user: {}, db: {}",
                        currentUser, db);
            }
            return false;
        }
        readLock();
        try {
            Set<Role> roles = getRolesByUserWithLdap(currentUser);
            PrivBitSet savedPrivs = PrivBitSet.of();
            for (Role role : roles) {
                if (role.checkDbPriv(ctl, db, wanted, savedPrivs)) {
                    return true;
                }
            }
            return false;
        } finally {
            readUnlock();
        }

    }

    // ==== Table ====
    protected boolean checkTblPriv(UserIdentity currentUser, String ctl, String db, String tbl, PrivPredicate wanted) {
        return checkTblPriv(currentUser, ctl, db, tbl, wanted, null);
    }

    boolean checkTblPriv(UserIdentity currentUser, String ctl, String db, String tbl, PrivPredicate wanted,
            UnaryOperator<String> tableNameKey) {
        if (wanted.getPrivs().containsNodePriv()) {
            if (LOG.isDebugEnabled()) {
                LOG.debug("should check NODE priv in GLOBAL level. user: {}, db: {}, tbl: {}", currentUser, db, tbl);
            }
            return false;
        }
        readLock();
        try {
            Set<Role> roles = getRolesByUserWithLdap(currentUser);
            PrivBitSet savedPrivs = PrivBitSet.of();
            for (Role role : roles) {
                boolean allowed = tableNameKey == null ? role.checkTblPriv(ctl, db, tbl, wanted, savedPrivs)
                        : role.checkTblPriv(ctl, db, tbl, wanted, savedPrivs, tableNameKey);
                if (allowed) {
                    return true;
                }
            }
            return false;
        } finally {
            readUnlock();
        }
    }

    // ==== Column ====
    // The reason why this method throws an exception instead of returning a boolean is to
    // indicate which col does not have permission
    protected void checkColsPriv(UserIdentity currentUser, String ctl, String db, String tbl, Set<String> cols,
            PrivPredicate wanted) throws AuthorizationException {
        Set<Role> roles = getRolesByUserWithLdap(currentUser);
        for (String col : cols) {
            if (!checkColPriv(ctl, db, tbl, col, wanted, roles)) {
                throw new AuthorizationException(String.format(
                        "Permission denied: user [%s] does not have privilege for [%s] command on [%s].[%s].[%s].[%s]",
                        currentUser, wanted, ctl, db, tbl, col));
            }
        }
    }

    private boolean checkColPriv(String ctl, String db, String tbl,
            String col, PrivPredicate wanted, Set<Role> roles) {
        PrivBitSet savedPrivs = PrivBitSet.of();
        for (Role role : roles) {
            if (role.checkColPriv(ctl, db, tbl, col, wanted, savedPrivs)) {
                return true;
            }
        }
        return false;
    }

    // ==== Resource ====
    protected boolean checkResourcePriv(UserIdentity currentUser, String resourceName, PrivPredicate wanted) {
        readLock();
        try {
            Set<Role> roles = getRolesByUserWithLdap(currentUser);
            PrivBitSet savedPrivs = PrivBitSet.of();
            for (Role role : roles) {
                if (role.checkResourcePriv(resourceName, wanted, savedPrivs)) {
                    return true;
                }
            }
            return false;
        } finally {
            readUnlock();
        }
    }

    // ==== Storage Vault ====
    protected boolean checkStorageVaultPriv(UserIdentity currentUser, String storageVaultName, PrivPredicate wanted) {
        readLock();
        try {
            Set<Role> roles = getRolesByUserWithLdap(currentUser);
            PrivBitSet savedPrivs = PrivBitSet.of();
            for (Role role : roles) {
                if (role.checkStorageVaultPriv(storageVaultName, wanted, savedPrivs)) {
                    return true;
                }
            }
            return false;
        } finally {
            readUnlock();
        }
    }

    // ==== Workload Group ====
    protected boolean checkWorkloadGroupPriv(UserIdentity currentUser, String workloadGroupName, PrivPredicate wanted) {
        readLock();
        try {
            // currently stream load not support ip based auth, so normal should not auth temporary
            // need remove later
            if (WorkloadGroupMgr.DEFAULT_GROUP_NAME.equals(workloadGroupName)) {
                return true;
            }

            Set<Role> roles = getRolesByUserWithLdap(currentUser);
            PrivBitSet savedPrivs = PrivBitSet.of();
            for (Role role : roles) {
                if (role.checkWorkloadGroupPriv(workloadGroupName, wanted, savedPrivs)) {
                    return true;
                }
            }
            // placement: USAGE through the person's own roles in an SU-narrowed session
            return placementUsageThroughOwnRoles(currentUser, wanted,
                    role -> grantsWorkloadGroupUsage(role, workloadGroupName));
        } finally {
            readUnlock();
        }
    }

    // ==== cloud ====
    protected boolean checkCloudPriv(UserIdentity currentUser, String cloudName,
            PrivPredicate wanted, ResourceTypeEnum type) {
        readLock();
        try {
            ConnectContext ctx = ConnectContext.get();
            if (ctx != null) {
                if (ctx.getNoAuth()) {
                    return true;
                }
            }
            Set<Role> roles = getRolesByUserWithLdap(currentUser);
            PrivBitSet savedPrivs = PrivBitSet.of();
            for (Role role : roles) {
                if (role.checkCloudPriv(cloudName, wanted, type, savedPrivs)) {
                    return true;
                }
            }
            // compute-group USAGE is placement (see placementOnlyRoles); stage and storage-vault
            // usage are data access and stay on the narrowed set
            return type == ResourceTypeEnum.CLUSTER
                    && placementUsageThroughOwnRoles(currentUser, wanted,
                            role -> grantsComputeGroupUsage(role, cloudName));
        } finally {
            readUnlock();
        }
    }

    /** Whether LDAP authentication is on and names this user: the existence probe of an LDAP-only account. */
    public boolean ldapUserExists(String qualifiedUser) {
        return isLdapAuthEnabled() && ldapManager.doesUserExist(qualifiedUser);
    }

    // Check if LDAP authentication is enabled.
    private boolean isLdapAuthEnabled() {
        return AuthenticateType.getAuthTypeConfig() == AuthenticateType.LDAP;
    }

    public void createUser(CreateUserInfo info) throws DdlException {
        AuthenticationIntegrationMgr integrations = Env.getCurrentEnv().getAuthenticationIntegrationMgr();
        integrations.readLock();
        try {
            String integration = info.getAuthIntegration();
            String identity = integration == null ? null : normalizeAuthenticationBinding(info.getUserIdent(),
                    integration, info.getAuthIdentity(), info.getPasswordOptions());
            createUserInternal(info.getUserIdent(), info.getRole(),
                    integration == null ? info.getPassword() : newBoundPassword(), info.isIfNotExist(),
                    info.getPasswordOptions(), info.getComment(), info.getUserId(), false, integration, identity);
        } finally {
            integrations.readUnlock();
        }
    }

    public void replayCreateUser(PrivInfo privInfo) {
        try {
            createUserInternal(privInfo.getUserIdent(), privInfo.getRole(), privInfo.getPasswd(), false,
                    privInfo.getPasswordOptions(), privInfo.getComment(), privInfo.getUserId(), true,
                    privInfo.getAuthIntegration(), privInfo.getAuthIdentity());
        } catch (DdlException e) {
            LOG.error("should not happen", e);
        }
    }

    private void createUserInternal(UserIdentity userIdent, String roleName, byte[] password,
            boolean ignoreIfExists, PasswordOptions passwordOptions, String comment, String userId, boolean isReplay)
            throws DdlException {
        createUserInternal(userIdent, roleName, password, ignoreIfExists, passwordOptions, comment, userId,
                isReplay, null, null);
    }

    private void createUserInternal(UserIdentity userIdent, String roleName, byte[] password,
            boolean ignoreIfExists, PasswordOptions passwordOptions, String comment, String userId, boolean isReplay,
            String authIntegration, String authIdentity) throws DdlException {
        writeLock();
        try {
            // check if role exist
            Role role = null;
            if (roleName != null) {
                role = roleManager.getRole(roleName);
                if (role == null) {
                    throw new DdlException("Role: " + roleName + " does not exist");
                }
            }

            // check if user already exist
            if (doesUserExist(userIdent)) {
                if (ignoreIfExists) {
                    LOG.info("user exists, ignored to create user: {}, is replay: {}", userIdent, isReplay);
                    return;
                }
                throw new DdlException("User " + userIdent + " already exist");
            }

            if (!isReplay && authIntegration != null) {
                userManager.checkDomainAuthenticationBinding(userIdent);
            }

            // create user
            try {
                // we should not throw AnalysisException at here,so transfer it
                User user = userManager.createUser(userIdent, password, null, false, comment);
                user.setAuthenticationBinding(authIntegration, authIdentity);
                if (Strings.isNullOrEmpty(user.getUserId())) {
                    user.setUserId(userId);
                }
            } catch (PatternMatcherException e) {
                throw new DdlException("create user failed,", e);
            }
            if (password != null && authIntegration == null) {
                // save password to password history
                passwdPolicyManager.updatePassword(userIdent, password);
            }
            // 4.create defaultRole
            Role defaultRole = roleManager.createDefaultRole(userIdent);
            // 5.create user role
            userRoleManager.addUserRole(userIdent, defaultRole.getRoleName());
            if (role != null) {
                userRoleManager.addUserRole(userIdent, roleName);
            }
            // other user properties
            propertyMgr.addUserResource(userIdent.getQualifiedUser());
            MetricRepo.updateUserConnectionMaxMetric(this, userIdent.getQualifiedUser(),
                    propertyMgr.getMaxConn(userIdent.getQualifiedUser()));

            // 5. update password policy
            passwdPolicyManager.updatePolicy(userIdent, authIntegration == null ? password : null, passwordOptions);

            if (!isReplay) {
                PrivInfo privInfo = new PrivInfo(userIdent, null, password,
                        roleName, passwordOptions, comment, userId);
                privInfo.setAuthenticationBinding(authIntegration, authIdentity);
                Env.getCurrentEnv().getEditLog().logCreateUser(privInfo);
            }
            LOG.info("finished to create user: {}, is replay: {}", userIdent, isReplay);
        } finally {
            writeUnlock();
        }
    }

    public void dropUser(UserIdentity userIdent, boolean ignoreIfNonExists)  throws DdlException {
        dropUserInternal(userIdent, ignoreIfNonExists, false);
    }

    public void replayDropUser(UserIdentity userIdent) {
        try {
            dropUserInternal(userIdent, false, true);
        } catch (DdlException e) {
            LOG.error("should not happen", e);
        }
    }

    private void dropUserInternal(UserIdentity userIdent, boolean ignoreIfNonExists, boolean isReplay)
            throws DdlException {
        writeLock();
        try {
            // check if user exists
            if (!doesUserExist(userIdent)) {
                if (ignoreIfNonExists) {
                    LOG.info("user non exists, ignored to drop user: {}, is replay: {}",
                            userIdent.getQualifiedUser(), isReplay);
                    return;
                }
                throw new DdlException(String.format("User `%s`@`%s` does not exist.",
                        userIdent.getQualifiedUser(), userIdent.getHost()));
            }
            // drop default role
            roleManager.removeDefaultRole(userIdent);
            // drop user role
            userRoleManager.dropUser(userIdent);
            passwdPolicyManager.dropUser(userIdent);
            userManager.removeUser(userIdent);
            if (CollectionUtils.isEmpty(userManager.getUserByName(userIdent.getQualifiedUser()))) {
                propertyMgr.dropUser(userIdent);
                MetricRepo.removeUserConnectionMaxMetric(this, userIdent.getQualifiedUser());
            }

            if (!isReplay) {
                Env.getCurrentEnv().getEditLog().logNewDropUser(userIdent);
            }
            LOG.info("finished to drop user: {}, is replay: {}", userIdent.getQualifiedUser(), isReplay);
        } finally {
            writeUnlock();
        }
    }

    public void grantRoleCommand(GrantRoleCommand command) throws DdlException {
        grantInternal(command.getUserIdentity(), command.getRoles(), false);
    }

    public void grantTablePrivilegeCommand(GrantTablePrivilegeCommand command) throws DdlException {
        PrivBitSet privs = PrivBitSet.of(command.getPrivileges());
        grantInternal(command.getUserIdentity().orElse(null), command.getRole().orElse(null), command.getTablePattern(),
                    privs, command.getColPrivileges(), true /* err on non exist */, false /* not replay */);
    }

    public void grantResourcePrivilegeCommand(GrantResourcePrivilegeCommand command) throws DdlException {
        if (command.getResourcePattern().isPresent()) {
            PrivBitSet privs = PrivBitSet.of(command.getPrivileges());
            grantInternal(command.getUserIdentity().orElse(null), command.getRole().orElse(null),
                    command.getResourcePattern().orElse(null), privs, true /* err on non exist */,
                    false /* not replay */);
        } else if (command.getWorkloadGroupPattern().isPresent()) {
            PrivBitSet privs = PrivBitSet.of(command.getPrivileges());
            grantInternal(command.getUserIdentity().orElse(null), command.getRole().orElse(null),
                    command.getWorkloadGroupPattern().orElse(null),
                    privs, true /* err on non exist */, false /* not replay */);
        }
    }

    public void replayGrant(PrivInfo privInfo) {
        try {
            PrivBitSet privs = privInfo.getPrivs();
            Role.compatibilityAuthIndexChange(privs);
            if (privInfo.getTblPattern() != null) {
                grantInternal(privInfo.getUserIdent(), privInfo.getRole(),
                        privInfo.getTblPattern(), privs, privInfo.getColPrivileges(),
                        true /* err on non exist */, true /* is replay */);
            } else if (privInfo.getResourcePattern() != null) {
                grantInternal(privInfo.getUserIdent(), privInfo.getRole(),
                        privInfo.getResourcePattern(), privs,
                        true /* err on non exist */, true /* is replay */);
            } else if (privInfo.getWorkloadGroupPattern() != null) {
                grantInternal(privInfo.getUserIdent(), privInfo.getRole(),
                        privInfo.getWorkloadGroupPattern(), privs,
                        true /* err on non exist */, true /* is replay */);
            } else {
                grantInternal(privInfo.getUserIdent(), privInfo.getRoles(), true);
            }
        } catch (DdlException e) {
            LOG.error("should not happen", e);
        }
    }

    // grant for TablePattern
    // if no role,role is default role of userIdent
    private void grantInternal(UserIdentity userIdent, String role, TablePattern tblPattern, PrivBitSet privs,
            Map<ColPrivilegeKey, Set<String>> colPrivileges, boolean errOnNonExist, boolean isReplay)
            throws DdlException {
        if (!isReplay) {
            checkTablePatternExist(tblPattern, privs);
        }
        writeLock();
        try {
            if (role == null) {
                if (!doesUserExist(userIdent)) {
                    throw new DdlException("user " + userIdent + " does not exist");
                }
                role = roleManager.getUserDefaultRoleName(userIdent);
            }
            Role newRole = new Role(role, tblPattern, privs, colPrivileges);
            roleManager.addOrMergeRole(newRole, false /* err on exist */);
            if (!isReplay) {
                PrivInfo info = new PrivInfo(userIdent, tblPattern, privs, null, role, colPrivileges);
                Env.getCurrentEnv().getEditLog().logGrantPriv(info);
            }
            LOG.info("finished to grant privilege. is replay: {}", isReplay);
        } finally {
            writeUnlock();
        }
    }

    private void checkTablePatternExist(TablePattern tablePattern, PrivBitSet privs) throws DdlException {
        Objects.requireNonNull(tablePattern, "tablePattern can not be null");
        Objects.requireNonNull(privs, "privs can not be null");
        if (privs.containsPrivs(Privilege.CREATE_PRIV)) {
            return;
        }
        PrivLevel privLevel = tablePattern.getPrivLevel();
        if (privLevel == PrivLevel.GLOBAL) {
            return;
        }
        CatalogIf catalog = Env.getCurrentEnv().getCatalogMgr().getCatalog(tablePattern.getQualifiedCtl());
        if (catalog == null) {
            throw new DdlException("catalog:" + tablePattern.getQualifiedCtl() + " does not exist");
        }
        if (privLevel == PrivLevel.CATALOG) {
            return;
        }
        DatabaseIf db = catalog.getDbNullable(tablePattern.getQualifiedDb());
        if (db == null) {
            throw new DdlException("database:" + tablePattern.getQualifiedDb() + " does not exist");
        }
        if (privLevel == PrivLevel.DATABASE) {
            return;
        }
        TableIf table = db.getTableNullable(tablePattern.getTbl());
        if (table == null) {
            throw new DdlException("table:" + tablePattern.getTbl() + " does not exist");
        }
    }

    // grant for ResourcePattern
    private void grantInternal(UserIdentity userIdent, String role, ResourcePattern resourcePattern, PrivBitSet privs,
            boolean errOnNonExist, boolean isReplay) throws DdlException {
        writeLock();
        try {
            if (role == null) {
                role = roleManager.getUserDefaultRoleName(userIdent);
            }

            Role newRole = new Role(role, resourcePattern, privs);
            roleManager.addOrMergeRole(newRole, false /* err on exist */);

            if (!isReplay) {
                PrivInfo info = new PrivInfo(userIdent, resourcePattern, privs, null, role);
                Env.getCurrentEnv().getEditLog().logGrantPriv(info);
            }
            LOG.info("finished to grant resource privilege. is replay: {}", isReplay);
        } finally {
            writeUnlock();
        }
    }

    private void grantInternal(UserIdentity userIdent, String role, WorkloadGroupPattern workloadGroupPattern,
            PrivBitSet privs, boolean errOnNonExist, boolean isReplay) throws DdlException {
        if (!isReplay) {
            if (!FeConstants.runningUnitTest) {
                if (!"%".equals(workloadGroupPattern.getworkloadGroupName()) && !Env.getCurrentEnv()
                        .getWorkloadGroupMgr()
                        .isWorkloadGroupExists(workloadGroupPattern.getworkloadGroupName())) {
                    throw new DdlException(
                            "Can not find workload group " + workloadGroupPattern.getworkloadGroupName());
                }
            }
        }
        writeLock();
        try {
            if (role == null) {
                role = roleManager.getUserDefaultRoleName(userIdent);
            }

            Role newRole = new Role(role, workloadGroupPattern, privs);
            roleManager.addOrMergeRole(newRole, false /* err on exist */);

            if (!isReplay) {
                PrivInfo info = new PrivInfo(userIdent, workloadGroupPattern, privs, null, role);
                Env.getCurrentEnv().getEditLog().logGrantPriv(info);
            }
            LOG.info("finished to grant workload group privilege. is replay: {}", isReplay);
        } finally {
            writeUnlock();
        }
    }

    // grant for roles
    private void grantInternal(UserIdentity userIdent, List<String> roles, boolean isReplay) throws DdlException {
        writeLock();
        try {
            if (userManager.getUserByUserIdentity(userIdent) == null) {
                throw new DdlException("user: " + userIdent + " does not exist");
            }
            // roles must exist
            for (String roleName : roles) {
                if (roleManager.getRole(roleName) == null) {
                    throw new DdlException("role:" + roleName + " does not exist");
                }
            }
            userRoleManager.addUserRoles(userIdent, roles);
            if (!isReplay) {
                PrivInfo info = new PrivInfo(userIdent, roles);
                Env.getCurrentEnv().getEditLog().logGrantPriv(info);
            }
            LOG.info("finished to grant role privilege. is replay: {}", isReplay);
        } finally {
            writeUnlock();
        }
    }


    // return true if user ident exist
    public boolean doesUserExist(UserIdentity userIdent) {
        return userManager.userIdentityExist(userIdent, false);
    }

    // Check whether the user exists. If the user exists, return UserIdentity, otherwise return null.
    public UserIdentity getCurrentUserIdentity(UserIdentity userIdent) {
        readLock();
        try {
            if (doesUserExist(userIdent)) {
                return userIdent;
            }
            return null;
        } finally {
            readUnlock();
        }
    }

    // revoke role
    public void revokeRole(RevokeRoleCommand command) throws DdlException {
        revokeInternal(command.getUserIdentity(), command.getRoles(), false);
    }

    // revoke resource
    public void revokeResourcePrivilegeCommand(RevokeResourcePrivilegeCommand command) throws DdlException {
        if (command.getResourcePattern().isPresent()) {
            PrivBitSet privs = PrivBitSet.of(command.getPrivileges());
            revokeInternal(command.getUserIdentity().orElse(null), command.getRole().orElse(null),
                    command.getResourcePattern().orElse(null), privs,
                    true /* err on non exist */, false /* is replay */);
        } else if (command.getWorkloadGroupPattern().isPresent()) {
            PrivBitSet privs = PrivBitSet.of(command.getPrivileges());
            revokeInternal(command.getUserIdentity().orElse(null), command.getRole().orElse(null),
                    command.getWorkloadGroupPattern().orElse(null), privs,
                    true /* err on non exist */, false /* is replay */);
        }
    }

    // revoke table
    public void revokeTablePrivilegeCommand(RevokeTablePrivilegeCommand command) throws DdlException {
        PrivBitSet privs = PrivBitSet.of(command.getPrivileges());
        revokeInternal(command.getUserIdentity().orElse(null), command.getRole().orElse(null),
                command.getTablePattern(), privs, command.getColPrivileges(),
                true /* err on non exist */, false /* is replay */);
    }

    public void replayRevoke(PrivInfo info) {
        try {
            PrivBitSet privs = info.getPrivs();
            Role.compatibilityAuthIndexChange(privs);
            if (info.getTblPattern() != null) {
                revokeInternal(info.getUserIdent(), info.getRole(), info.getTblPattern(), privs,
                        info.getColPrivileges(), true /* err on non exist */, true /* is replay */);
            } else if (info.getResourcePattern() != null) {
                revokeInternal(info.getUserIdent(), info.getRole(), info.getResourcePattern(), privs,
                        true /* err on non exist */, true /* is replay */);
            } else if (info.getWorkloadGroupPattern() != null) {
                revokeInternal(info.getUserIdent(), info.getRole(), info.getWorkloadGroupPattern(), privs,
                        true /* err on non exist */, true /* is replay */);
            } else {
                revokeInternal(info.getUserIdent(), info.getRoles(), true /* is replay */);
            }
        } catch (DdlException e) {
            LOG.error("should not happened", e);
        }
    }

    private void revokeInternal(UserIdentity userIdent, String role, TablePattern tblPattern,
            PrivBitSet privs, Map<ColPrivilegeKey, Set<String>> colPrivileges, boolean errOnNonExist, boolean isReplay)
            throws DdlException {
        writeLock();
        try {
            if (role == null) {
                role = roleManager.getUserDefaultRoleName(userIdent);
            }
            // Historical mixed revokes could be logged without a matching table grant.
            boolean allowMissingTableGrant = isReplay && MapUtils.isNotEmpty(colPrivileges) && !privs.isEmpty();
            roleManager.revokePrivs(role, tblPattern, privs, colPrivileges, errOnNonExist, allowMissingTableGrant);

            if (!isReplay) {
                PrivInfo info = new PrivInfo(userIdent, tblPattern, privs, null, role, colPrivileges);
                Env.getCurrentEnv().getEditLog().logRevokePriv(info);
            }
            LOG.info("finished to revoke privilege. is replay: {}", isReplay);
        } finally {
            writeUnlock();
        }
    }

    private void revokeInternal(UserIdentity userIdent, String role, ResourcePattern resourcePattern,
            PrivBitSet privs, boolean errOnNonExist, boolean isReplay) throws DdlException {
        writeLock();
        try {
            if (role == null) {
                role = roleManager.getUserDefaultRoleName(userIdent);
            }

            // revoke privs from role
            roleManager.revokePrivs(role, resourcePattern, privs, errOnNonExist);

            if (!isReplay) {
                PrivInfo info = new PrivInfo(userIdent, resourcePattern, privs, null, role);
                Env.getCurrentEnv().getEditLog().logRevokePriv(info);
            }
            LOG.info("finished to revoke privilege. is replay: {}", isReplay);
        } finally {
            writeUnlock();
        }
    }

    private void revokeInternal(UserIdentity userIdent, String role, WorkloadGroupPattern workloadGroupPattern,
            PrivBitSet privs, boolean errOnNonExist, boolean isReplay) throws DdlException {
        writeLock();
        try {
            if (role == null) {
                role = roleManager.getUserDefaultRoleName(userIdent);
            }

            // revoke privs from role
            roleManager.revokePrivs(role, workloadGroupPattern, privs, errOnNonExist);

            if (!isReplay) {
                PrivInfo info = new PrivInfo(userIdent, workloadGroupPattern, privs, null, role);
                Env.getCurrentEnv().getEditLog().logRevokePriv(info);
            }
            LOG.info("finished to revoke privilege. is replay: {}", isReplay);
        } finally {
            writeUnlock();
        }
    }

    // revoke for roles
    private void revokeInternal(UserIdentity userIdent, List<String> roles, boolean isReplay) throws DdlException {
        writeLock();
        try {
            if (userManager.getUserByUserIdentity(userIdent) == null) {
                throw new DdlException("user: " + userIdent + " does not exist");
            }
            // roles must exist
            for (String roleName : roles) {
                if (roleManager.getRole(roleName) == null) {
                    throw new DdlException("role:" + roleName + " does not exist");
                }
            }
            userRoleManager.removeUserRoles(userIdent, roles);
            if (!isReplay) {
                PrivInfo info = new PrivInfo(userIdent, roles);
                Env.getCurrentEnv().getEditLog().logRevokePriv(info);
            }
            LOG.info("finished to revoke role privilege. is replay: {}", isReplay);
        } finally {
            writeUnlock();
        }
    }

    public void setPassword(UserIdentity userIdentity, byte[] password) throws DdlException {
        setPasswordInternal(userIdentity, password, null, true /* err on non exist */,
                false /* set by resolver */, false);
    }

    // MySQL-compatible SET PASSWORD ... RETAIN CURRENT PASSWORD: keep the
    // previous password valid as the secondary password.
    public void setPassword(UserIdentity userIdentity, byte[] password,
            boolean retainCurrent) throws DdlException {
        setPasswordInternal(userIdentity, password, null, true /* err on non exist */,
                false /* set by resolver */, retainCurrent, false);
    }

    public void replaySetPassword(PrivInfo info) {
        try {
            setPasswordInternal(info.getUserIdent(), info.getPasswd(), null, true /* err on non exist */,
                    false /* set by resolver */, info.isRetainPasswd(), true, true, info.getAuthIntegration(),
                    info.getAuthIdentity());
        } catch (DdlException e) {
            LOG.error("should not happened", e);
        }
    }

    public void setPasswordInternal(UserIdentity userIdent, byte[] password, UserIdentity domainUserIdent,
            boolean errOnNonExist, boolean setByResolver, boolean isReplay) throws DdlException {
        setPasswordInternal(userIdent, password, domainUserIdent, errOnNonExist, setByResolver,
                false /* retain current password */, isReplay);
    }

    public void setPasswordInternal(UserIdentity userIdent, byte[] password, UserIdentity domainUserIdent,
            boolean errOnNonExist, boolean setByResolver, boolean retainCurrent,
            boolean isReplay) throws DdlException {
        setPasswordInternal(userIdent, password, domainUserIdent, errOnNonExist, setByResolver,
                retainCurrent, isReplay, false, null, null);
    }

    private void setPasswordInternal(UserIdentity userIdent, byte[] password, UserIdentity domainUserIdent,
            boolean errOnNonExist, boolean setByResolver, boolean retainCurrent, boolean isReplay,
            boolean replaceBinding, String authIntegration, String authIdentity) throws DdlException {
        Preconditions.checkArgument(!setByResolver || domainUserIdent != null, setByResolver + ", " + domainUserIdent);
        writeLock();
        try {
            User user = userManager.getUserByUserIdentity(userIdent);
            boolean wasBound = user != null && user.isAuthenticationBound();
            if (!isReplay && !replaceBinding && wasBound) {
                throw new DdlException("SET PASSWORD is not supported for authentication-bound users; "
                        + "use ALTER USER ... IDENTIFIED BY");
            }
            if (!isReplay && authIntegration != null) {
                userManager.checkDomainAuthenticationBinding(userIdent);
            }
            if (!isReplay && retainCurrent && (wasBound || authIntegration != null)) {
                // The "current password" of an authentication-bound account is a
                // generated placeholder nobody holds: there is nothing to retain
                // on the way out of a binding, and nothing worth keeping on the
                // way in (native authentication is refused while bound).
                throw new DdlException("Current password cannot be retained for user " + userIdent
                        + (wasBound ? " because the account is bound to an authentication integration"
                                : " while binding it to an authentication integration"));
            }
            if (!isReplay && authIntegration == null) {
                if (!passwdPolicyManager.checkPasswordHistory(userIdent, password)) {
                    ErrorReport.reportDdlException(ErrorCode.ERR_CREDENTIALS_CONTRADICT_TO_HISTORY,
                            userIdent.getQualifiedUser(), userIdent.getHost());
                }
                if (retainCurrent) {
                    // MySQL-compatible RETAIN CURRENT PASSWORD constraint:
                    // "If you specify RETAIN CURRENT PASSWORD for an account
                    // that has an empty primary password, the statement
                    // fails." Checked here (not only at analysis) so every
                    // caller is covered; skipped on replay (the journal
                    // already passed this check). NB an EMPTY NEW password is
                    // NOT an error — it empties the secondary as well (MySQL
                    // semantics, handled in UserManager.setPassword).
                    if (user == null || user.getPassword() == null
                            || user.getPassword().getPassword() == null
                            || user.getPassword().getPassword().length == 0) {
                        throw new DdlException(
                                "Current password cannot be retained for user " + userIdent
                                        + " because it does not exist or is empty");
                    }
                }
            }
            // An authentication-binding transition (into, out of or between
            // integrations) retires the retained secondary password instead of
            // carrying it: MySQL discards the secondary password when the
            // authentication plugin changes, and the bound-user guard refuses
            // native logins only WHILE the account is bound, so a password
            // retained before the external-authentication period would
            // otherwise come back to life beside the new one once the account
            // returns to native authentication. Derived from the account's
            // state and the journal's binding, so a follower replays the same
            // outcome.
            boolean bindingChanges = wasBound || authIntegration != null;
            userManager.setPassword(userIdent, password, errOnNonExist, retainCurrent, bindingChanges);
            if (replaceBinding && user != null) {
                user.setAuthenticationBinding(authIntegration, authIdentity);
            }
            if (authIntegration != null) {
                passwdPolicyManager.clearPasswordPolicy(userIdent);
            }
            if (password != null && authIntegration == null) {
                // save password to password history
                passwdPolicyManager.updatePassword(userIdent, password);
            }
            if (userIdent.isDomain() && user != null) {
                userManager.refreshAuthenticationBinding(userIdent);
            }

            if (!isReplay) {
                PrivInfo info = new PrivInfo(userIdent, null, password, null, null, retainCurrent);
                info.setAuthenticationBinding(authIntegration, authIdentity);
                Env.getCurrentEnv().getEditLog().logSetPassword(info);
            }
        } finally {
            writeUnlock();
        }
        LOG.info("finished to set password for {}. is replay: {}, retain current: {}",
                userIdent, isReplay, retainCurrent);
    }

    /**
     * MySQL-compatible "ALTER USER ... DISCARD OLD PASSWORD": drop the
     * retained secondary password. Not a password change, so the password
     * policy state (history, creation time) is left untouched.
     *
     * <p>Journaled as an OP_ALTER_USER entry whose carrier op is
     * SET_PASSWORD_POLICY with every option UNSET plus a discard marker
     * ({@link AlterUserOperationLog#discardOldPassword}). An FE binary
     * without this feature ignores the marker and replays a policy update
     * that changes nothing, so the journal stays readable by pre-feature
     * binaries with no side effect. A new AlterUserOpType name is not an
     * option there (an unknown enum name deserializes as null and fails
     * replay), and neither is OP_SET_PASSWORD with the unchanged primary (a
     * pre-feature binary's set-password replay appends that primary to the
     * password history and refreshes the password creation time).
     */
    private void discardOldPasswordInternal(UserIdentity userIdent, boolean isReplay) throws DdlException {
        writeLock();
        try {
            userManager.discardOldPassword(userIdent, true /* err on non exist */);
            if (userIdent.isDomain()) {
                userManager.refreshAuthenticationBinding(userIdent);
            }
            if (!isReplay) {
                Env.getCurrentEnv().getEditLog().logAlterUser(AlterUserOperationLog.discardOldPassword(userIdent));
            }
        } finally {
            writeUnlock();
        }
        LOG.info("finished to discard old password for {}. is replay: {}", userIdent, isReplay);
    }

    public void setLdapPassword(String ldapPassword) throws DdlException {
        LdapInfo newInfo;
        try {
            newInfo = new LdapInfo(ldapPassword);
        } catch (IOException e) {
            throw new DdlException(e.getMessage(), e);
        }
        writeLock();
        try {
            Env.getCurrentEnv().getEditLog().logSetLdapPassword(newInfo);
            ldapInfo = newInfo;
        } finally {
            writeUnlock();
        }
        LOG.info("finished to set ldap password.");
    }

    public void replaySetLdapPassword(LdapInfo info) {
        ldapInfo = info;
        if (LOG.isDebugEnabled()) {
            LOG.debug("finish replaying ldap admin password.");
        }
    }

    public void refreshLdap(RefreshLdapCommand command) {
        ldapManager.refresh(command.getIsAll(), command.getUser());
    }

    public void createRole(String role, boolean ignoreIfExists, String comment) throws DdlException {
        createRoleInternal(role, ignoreIfExists, comment, false);
    }

    public void alterRole(String role, String comment) throws DdlException {
        alterRoleInternal(role, comment, false);
    }

    public void replayCreateRole(PrivInfo info) {
        try {
            createRoleInternal(info.getRole(), false, info.getComment(), true);
        } catch (DdlException e) {
            LOG.error("should not happened", e);
        }
    }

    public void replayAlterRole(PrivInfo info) {
        try {
            alterRoleInternal(info.getRole(), info.getComment(), true);
        } catch (DdlException e) {
            LOG.error("should not happened", e);
        }
    }

    private void alterRoleInternal(String roleName, String comment, boolean isReplay) throws DdlException {
        Role role = roleManager.getRole(roleName);
        if (role == null) {
            throw new DdlException("Role " + roleName + " not exist");
        }
        role.setComment(comment);
        if (!isReplay) {
            PrivInfo info = new PrivInfo(roleName, comment);
            Env.getCurrentEnv().getEditLog().logAlterRole(info);
        }
    }

    private void createRoleInternal(String role, boolean ignoreIfExists, String comment, boolean isReplay)
            throws DdlException {
        Role emptyPrivsRole = new Role(role, comment);
        writeLock();
        try {
            if (ignoreIfExists && roleManager.getRole(role) != null) {
                LOG.info("role exists, ignored to create role: {}, is replay: {}", role, isReplay);
                return;
            }

            roleManager.addOrMergeRole(emptyPrivsRole, true /* err on exist */);

            if (!isReplay) {
                PrivInfo info = new PrivInfo(role, comment);
                Env.getCurrentEnv().getEditLog().logCreateRole(info);
            }
        } finally {
            writeUnlock();
        }
        LOG.info("finished to create role: {}, is replay: {}", role, isReplay);
    }

    public void dropRole(String role, boolean ignoreIfNonExists) throws DdlException {
        dropRoleInternal(role, ignoreIfNonExists, false);
    }

    public void replayDropRole(PrivInfo info) {
        try {
            dropRoleInternal(info.getRole(), false, true);
        } catch (DdlException e) {
            LOG.error("should not happened", e);
        }
    }

    private void dropRoleInternal(String role, boolean ignoreIfNonExists, boolean isReplay) throws DdlException {
        writeLock();
        try {
            if (ignoreIfNonExists && roleManager.getRole(role) == null) {
                LOG.info("role non exists, ignored to drop role: {}, is replay: {}", role, isReplay);
                return;
            }

            roleManager.dropRole(role, true /* err on non exist */);
            userRoleManager.dropRole(role);
            if (!isReplay) {
                PrivInfo info = new PrivInfo(null, null, null, role, null, null, "");
                Env.getCurrentEnv().getEditLog().logDropRole(info);
            }
        } finally {
            writeUnlock();
        }
        LOG.info("finished to drop role: {}, is replay: {}", role, isReplay);
    }

    public Set<UserIdentity> getRoleUsers(String roleName) {
        readLock();
        try {
            return userRoleManager.getUsersByRole(roleName);
        } finally {
            readUnlock();
        }
    }

    public void replayUpdateUserProperty(UserPropertyInfo propInfo) {
        try {
            updateUserPropertyInternal(propInfo.getUser(), propInfo.getProperties(), true /* is replay */);
        } catch (UserException e) {
            LOG.error("should not happened", e);
        }
    }

    public void updateUserPropertyInternal(String user, List<Pair<String, String>> properties, boolean isReplay)
            throws UserException {
        writeLock();
        try {
            propertyMgr.updateUserProperty(user, properties, isReplay);
            MetricRepo.updateUserConnectionMaxMetric(this, user, propertyMgr.getMaxConn(user));
            if (!isReplay) {
                UserPropertyInfo propertyInfo = new UserPropertyInfo(user, properties);
                Env.getCurrentEnv().getEditLog().logUpdateUserProperty(propertyInfo);
            }
            LOG.info("finished to set properties for user: {}", user);
        } catch (DdlException e) {
            if (isReplay && e.getMessage().contains("Unknown user property")) {
                LOG.warn("ReplayUpdateUserProperty failed, maybe FE rolled back version, " + e.getMessage());
            } else {
                throw e;
            }
        } finally {
            writeUnlock();
        }
    }

    public long getMaxConn(String qualifiedUser) {
        readLock();
        try {
            return propertyMgr.getMaxConn(qualifiedUser);
        } finally {
            readUnlock();
        }
    }

    public Map<String, Long> getMaxConnForAllUsers() {
        readLock();
        try {
            return propertyMgr.getMaxConnForAllUsers();
        } finally {
            readUnlock();
        }
    }

    public int getQueryTimeout(String qualifiedUser) {
        readLock();
        try {
            return propertyMgr.getQueryTimeout(qualifiedUser);
        } finally {
            readUnlock();
        }
    }

    public int getInsertTimeout(String qualifiedUser) {
        readLock();
        try {
            return propertyMgr.getInsertTimeout(qualifiedUser);
        } finally {
            readUnlock();
        }
    }

    public long getMaxQueryInstances(String qualifiedUser) {
        readLock();
        try {
            return propertyMgr.getMaxQueryInstances(qualifiedUser);
        } finally {
            readUnlock();
        }
    }

    public int getParallelFragmentExecInstanceNum(String qualifiedUser) {
        readLock();
        try {
            return propertyMgr.getParallelFragmentExecInstanceNum(qualifiedUser);
        } finally {
            readUnlock();
        }
    }

    public String[] getSqlBlockRules(String qualifiedUser) {
        readLock();
        try {
            return propertyMgr.getSqlBlockRules(qualifiedUser);
        } finally {
            readUnlock();
        }
    }

    public int getCpuResourceLimit(String qualifiedUser) {
        readLock();
        try {
            return propertyMgr.getCpuResourceLimit(qualifiedUser);
        } finally {
            readUnlock();
        }
    }

    public ComputeGroup getComputeGroup(String qualifiedUser) {
        readLock();
        try {
            return propertyMgr.getComputeGroup(qualifiedUser);
        } finally {
            readUnlock();
        }
    }

    public long getExecMemLimit(String qualifiedUser) {
        readLock();
        try {
            return propertyMgr.getExecMemLimit(qualifiedUser);
        } finally {
            readUnlock();
        }
    }

    public String getInitCatalog(String qualifiedUser) {
        readLock();
        try {
            return propertyMgr.getInitCatalog(qualifiedUser);
        } finally {
            readUnlock();
        }
    }

    public String getWorkloadGroup(String qualifiedUser) {
        readLock();
        try {
            return propertyMgr.getWorkloadGroup(qualifiedUser);
        } finally {
            readUnlock();
        }
    }

    public Pair<Boolean, String> isWorkloadGroupInUse(String groupName) {
        readLock();
        try {
            return propertyMgr.isWorkloadGroupInUse(groupName);
        } finally {
            readUnlock();
        }
    }

    public boolean getEnablePreferCachedRowset(String qualifiedUser) {
        readLock();
        try {
            return propertyMgr.getEnablePreferCachedRowset(qualifiedUser);
        } finally {
            readUnlock();
        }
    }

    public long getQueryFreshnessToleranceMs(String qualifiedUser) {
        readLock();
        try {
            return propertyMgr.getQueryFreshnessToleranceMs(qualifiedUser);
        } finally {
            readUnlock();
        }
    }

    public void getAllDomains(Set<String> allDomains) {
        readLock();
        try {
            userManager.getAllDomains(allDomains);
        } finally {
            readUnlock();
        }
    }

    // refresh all user set by domain resolver.
    public void refreshUserPrivEntriesByResovledIPs(Map<String, Set<String>> resolvedIPsMap) {
        writeLock();
        try {
            // 1. delete all user
            userManager.clearEntriesSetByResolver();
            // 2. add new user
            userManager.addUserPrivEntriesByResolvedIPs(resolvedIPsMap);
        } finally {
            writeUnlock();
        }
    }

    // return the auth info of specified user, or infos of all users, if user is not specified.
    // the returned columns are defined in AuthProcDir
    // the specified user identity should be the identity created by CREATE USER, same as result of
    // SELECT CURRENT_USER();
    public List<List<String>> getAuthInfo(UserIdentity specifiedUserIdent) {
        List<List<String>> userAuthInfos = Lists.newArrayList();
        readLock();
        try {
            if (specifiedUserIdent == null) {
                // get all users' auth info
                Map<String, List<User>> nameToUsers = userManager.getNameToUsers();
                for (List<User> users : nameToUsers.values()) {
                    for (User user : users) {
                        if (!user.isSetByDomainResolver()) {
                            getUserAuthInfo(userAuthInfos, user.getUserIdentity());
                        }
                    }
                }
            } else {
                getUserAuthInfo(userAuthInfos, specifiedUserIdent);
            }
        } finally {
            readUnlock();
        }
        return userAuthInfos;
    }

    /**
     * The Password column of SHOW ALL GRANTS and SHOW PROC '/auth': "Yes (dual)" while the account also holds
     * a retained secondary password (RETAIN CURRENT PASSWORD), so an administrator can list every account whose
     * previous password still authenticates without reading the audit log for RETAIN clauses.
     */
    private static String passwordColumnOf(User user) {
        if (!user.hasPassword()) {
            return "No";
        }
        return user.hasSecondaryPassword() ? "Yes (dual)" : "Yes";
    }

    private void getUserAuthInfo(List<List<String>> userAuthInfos, UserIdentity userIdent) {
        // AuthProcDir.TITLE_NAMES
        List<String> userAuthInfo = Lists.newArrayList();
        // ================= UserIdentity =======================
        userAuthInfo.add(userIdent.toString());
        String requireSan = Strings.isNullOrEmpty(userIdent.getSanRequirementSql())
                ? FeConstants.null_string
                : userIdent.getSanRequirementSql();
        if (!isAuthenticationBound(userIdent) && isLdapAuthEnabled()
                && ldapManager.doesUserExist(userIdent.getQualifiedUser())) {
            // ============== Comment ==============
            userAuthInfo.add(FeConstants.null_string);
            LdapUserInfo ldapUserInfo = ldapManager.getUserInfo(userIdent.getQualifiedUser());
            // ============== Password ==============
            userAuthInfo.add(ldapUserInfo.isSetPasswd() ? "Yes" : "No");
            // ============== RequireSan ==============
            userAuthInfo.add(requireSan);
            userAuthInfo.add("");
            // ============== Roles ==============
            userAuthInfo.add(Joiner.on(",").join(getRoleNamesByUserWithLdap(userIdent,
                    ConnectContext.get().getSessionVariable().showUserDefaultRole)));
        } else {
            User user = userManager.getUserByUserIdentity(userIdent);
            if (user == null) {
                userAuthInfo.add(FeConstants.null_string);
                userAuthInfo.add(FeConstants.null_string);
                userAuthInfo.add(FeConstants.null_string);
                userAuthInfo.add(FeConstants.null_string);
                userAuthInfo.add(FeConstants.null_string);
            } else {
                // ============== Comment ==============
                userAuthInfo.add(user.getComment());
                // ============== Password ==============
                userAuthInfo.add(user.isAuthenticationBound() ? "No" : passwordColumnOf(user));
                // ============== RequireSan ==============
                userAuthInfo.add(requireSan);
                userAuthInfo.add(Strings.nullToEmpty(user.getAuthIntegration()));
                // ============== Roles ==============
                if (narrowingOf(userIdent) != null) {
                    // an SU-narrowed session lists its narrowed set, not the identity's full role union
                    userAuthInfo.add(Joiner.on(",").join(getRoleNamesByUserWithLdap(userIdent,
                            ConnectContext.get().getSessionVariable().showUserDefaultRole)));
                } else {
                    userAuthInfo.add(Joiner.on(",").join(userRoleManager.getRolesByUser(userIdent,
                            ConnectContext.get().getSessionVariable().showUserDefaultRole)));
                }
            }
        }
        // ==============GlobalPrivs==============
        PrivBitSet globalPrivs = new PrivBitSet();
        List<PrivEntry> globalEntries = getUserGlobalPrivTable(userIdent).entries;
        if (!CollectionUtils.isEmpty(globalEntries)) {
            globalPrivs.or(globalEntries.get(0).privSet);
        }
        userAuthInfo.add(globalPrivs.isEmpty() ? FeConstants.null_string : globalPrivs.toString());
        // ============== CatalogPrivs ========================
        String ctlPrivs = getUserCtlPrivTable(userIdent).entries.stream()
                .map(entry -> String.format("%s: %s",
                        ((CatalogPrivEntry) entry).getOrigCtl(), entry.privSet))
                .collect(Collectors.joining("; "));
        if (Strings.isNullOrEmpty(ctlPrivs)) {
            ctlPrivs = FeConstants.null_string;
        }
        userAuthInfo.add(ctlPrivs);
        // ============== DatabasePrivs ==============
        List<String> dbPrivs = Lists.newArrayList();
        for (PrivEntry entry : getUserDbPrivTable(userIdent).entries) {
            DbPrivEntry dEntry = (DbPrivEntry) entry;
            PrivBitSet savedPrivs = dEntry.getPrivSet().copy();
            dbPrivs.add(String.format("%s.%s: %s", dEntry.getOrigCtl(), dEntry.getOrigDb(),
                    savedPrivs));
        }

        if (dbPrivs.isEmpty()) {
            userAuthInfo.add(FeConstants.null_string);
        } else {
            userAuthInfo.add(Joiner.on("; ").join(dbPrivs));
        }

        // tbl
        List<String> tblPrivs = Lists.newArrayList();
        for (PrivEntry entry : getUserTblPrivTable(userIdent).entries) {
            TablePrivEntry tEntry = (TablePrivEntry) entry;
            PrivBitSet savedPrivs = tEntry.getPrivSet().copy();
            tblPrivs.add(String.format("%s.%s.%s: %s", tEntry.getOrigCtl(), tEntry.getOrigDb(),
                    tEntry.getOrigTbl(), savedPrivs));
        }

        if (tblPrivs.isEmpty()) {
            userAuthInfo.add(FeConstants.null_string);
        } else {
            userAuthInfo.add(Joiner.on("; ").join(tblPrivs));
        }

        // col
        List<String> colPrivs = Lists.newArrayList();
        for (Entry<ColPrivilegeKey, Set<String>> entry : getUserColPrivMap(userIdent).entrySet()) {
            colPrivs.add(String.format("%s.%s.%s: %s%s", entry.getKey().getCtl(), entry.getKey().getDb(),
                    entry.getKey().getTbl(), entry.getKey().getPrivilege(), entry.getValue()));
        }

        if (colPrivs.isEmpty()) {
            userAuthInfo.add(FeConstants.null_string);
        } else {
            userAuthInfo.add(Joiner.on("; ").join(colPrivs));
        }

        // resource
        List<String> resourcePrivs = Lists.newArrayList();
        for (PrivEntry entry : getUserResourcePrivTable(userIdent).entries) {
            ResourcePrivEntry rEntry = (ResourcePrivEntry) entry;
            PrivBitSet savedPrivs = rEntry.getPrivSet().copy();
            resourcePrivs.add(rEntry.getOrigResource() + ": " + savedPrivs.toString());
        }

        if (resourcePrivs.isEmpty()) {
            userAuthInfo.add(FeConstants.null_string);
        } else {
            userAuthInfo.add(Joiner.on("; ").join(resourcePrivs));
        }

        // cloudCluster
        List<String> cloudClusterPrivs = Lists.newArrayList();
        for (PrivEntry entry : getUserCloudClusterPrivTable(userIdent).entries) {
            ResourcePrivEntry rEntry = (ResourcePrivEntry) entry;
            PrivBitSet savedPrivs = rEntry.getPrivSet().copy();
            cloudClusterPrivs.add(rEntry.getOrigResource() + ": " + savedPrivs.toString());
        }

        if (cloudClusterPrivs.isEmpty()) {
            userAuthInfo.add(FeConstants.null_string);
        } else {
            userAuthInfo.add(Joiner.on("; ").join(cloudClusterPrivs));
        }

        // cloudStage
        List<String> cloudStagePrivs = Lists.newArrayList();
        for (PrivEntry entry : getUserCloudStagePrivTable(userIdent).entries) {
            ResourcePrivEntry rEntry = (ResourcePrivEntry) entry;
            PrivBitSet savedPrivs = rEntry.getPrivSet().copy();
            cloudStagePrivs.add(rEntry.getOrigResource() + ": " + savedPrivs.toString());
        }

        if (cloudStagePrivs.isEmpty()) {
            userAuthInfo.add(FeConstants.null_string);
        } else {
            userAuthInfo.add(Joiner.on("; ").join(cloudStagePrivs));
        }

        // storage vault
        List<String> storageVaultPrivs = Lists.newArrayList();
        for (PrivEntry entry : getUserStorageVaultPrivTable(userIdent).entries) {
            ResourcePrivEntry rEntry = (ResourcePrivEntry) entry;
            PrivBitSet savedPrivs = rEntry.getPrivSet().copy();
            storageVaultPrivs.add(rEntry.getOrigResource() + ": " + savedPrivs.toString());
        }

        if (storageVaultPrivs.isEmpty()) {
            userAuthInfo.add(FeConstants.null_string);
        } else {
            userAuthInfo.add(Joiner.on("; ").join(storageVaultPrivs));
        }

        // workload group
        List<String> workloadGroupPrivs = Lists.newArrayList();
        for (PrivEntry entry : getUserWorkloadGroupPrivTable(userIdent).entries) {
            WorkloadGroupPrivEntry workloadGroupPrivEntry = (WorkloadGroupPrivEntry) entry;
            PrivBitSet savedPrivs = workloadGroupPrivEntry.getPrivSet().copy();
            workloadGroupPrivs.add(workloadGroupPrivEntry.getOrigWorkloadGroupName() + ": " + savedPrivs);
        }

        if (workloadGroupPrivs.isEmpty()) {
            userAuthInfo.add(FeConstants.null_string);
        } else {
            userAuthInfo.add(Joiner.on("; ").join(workloadGroupPrivs));
        }

        // compute groups
        if (cloudClusterPrivs.isEmpty()) {
            userAuthInfo.add(FeConstants.null_string);
        } else {
            userAuthInfo.add(Joiner.on("; ").join(cloudClusterPrivs));
        }

        userAuthInfos.add(userAuthInfo);
    }

    public void getUserRoleWorkloadGroupPrivs(List<List<String>> result, UserIdentity currentUserIdentity) {
        readLock();
        try {
            boolean isCurrentUserAdmin = checkGlobalPriv(currentUserIdentity, PrivPredicate.ADMIN);
            Map<String, List<User>> nameToUsers = userManager.getNameToUsers();
            for (List<User> users : nameToUsers.values()) {
                for (User user : users) {
                    if (!user.isSetByDomainResolver()) {
                        if (!isCurrentUserAdmin && !currentUserIdentity.equals(user.getUserIdentity())) {
                            continue;
                        }
                        String isGrantable = checkGlobalPriv(user.getUserIdentity(), PrivPredicate.ADMIN) ? "YES"
                                : "NO";

                        // workload group
                        for (PrivEntry entry : getUserWorkloadGroupPrivTable(user.getUserIdentity()).entries) {
                            WorkloadGroupPrivEntry workloadGroupPrivEntry = (WorkloadGroupPrivEntry) entry;
                            PrivBitSet savedPrivs = workloadGroupPrivEntry.getPrivSet().copy();

                            List<String> row = Lists.newArrayList();
                            row.add(user.getUserIdentity().toString());
                            row.add(workloadGroupPrivEntry.getOrigWorkloadGroupName());
                            row.add(savedPrivs.toString());
                            row.add(isGrantable);
                            result.add(row);
                        }
                    }
                }
            }

            Set<String> currentUserRole = null;
            if (!isCurrentUserAdmin) {
                if (narrowingOf(currentUserIdentity) != null) {
                    // a listing of GRANTS: the narrowed set in an SU-narrowed session (the lanes the
                    // session may run in are answered by the USAGE check, not listed here)
                    currentUserRole = getRoleNamesByUserWithLdap(currentUserIdentity, false);
                } else {
                    currentUserRole = userRoleManager.getRolesByUser(currentUserIdentity, false);
                    currentUserRole = currentUserRole == null ? new HashSet<>() : currentUserRole;
                }
            }
            roleManager.getRoleWorkloadGroupPrivs(result, currentUserRole);
        } finally {
            readUnlock();
        }
    }

    private ResourcePrivTable getUserCloudClusterPrivTable(UserIdentity userIdentity) {
        ResourcePrivTable table = new ResourcePrivTable();
        if (narrowingOf(userIdentity) != null) {
            // a listing of GRANTS: the narrowed set in an SU-narrowed session
            for (Role role : getRolesByUserWithLdap(userIdentity)) {
                table.merge(role.getCloudClusterPrivTable());
            }
            return table;
        }
        Set<String> roles = userRoleManager.getRolesByUser(userIdentity);
        for (String roleName : roles) {
            table.merge(roleManager.getRole(roleName).getCloudClusterPrivTable());
        }
        return table;
    }

    private ResourcePrivTable getUserCloudStagePrivTable(UserIdentity userIdentity) {
        ResourcePrivTable table = new ResourcePrivTable();
        if (narrowingOf(userIdentity) != null) {
            // stage usage is data access: the narrowed set in an SU-narrowed session, like checkCloudPriv
            for (Role role : getRolesByUserWithLdap(userIdentity)) {
                table.merge(role.getCloudStagePrivTable());
            }
            return table;
        }
        Set<String> roles = userRoleManager.getRolesByUser(userIdentity);
        for (String roleName : roles) {
            table.merge(roleManager.getRole(roleName).getCloudStagePrivTable());
        }
        return table;
    }

    private ResourcePrivTable getUserStorageVaultPrivTable(UserIdentity userIdentity) {
        ResourcePrivTable table = new ResourcePrivTable();
        if (narrowingOf(userIdentity) != null) {
            // storage-vault usage is data access: the narrowed set in an SU-narrowed session, like checkCloudPriv
            for (Role role : getRolesByUserWithLdap(userIdentity)) {
                table.merge(role.getStorageVaultPrivTable());
            }
            return table;
        }
        Set<String> roles = userRoleManager.getRolesByUser(userIdentity);
        for (String roleName : roles) {
            table.merge(roleManager.getRole(roleName).getStorageVaultPrivTable());
        }
        return table;
    }

    private GlobalPrivTable getUserGlobalPrivTable(UserIdentity userIdentity) {
        GlobalPrivTable table = new GlobalPrivTable();
        Set<Role> roles = getRolesByUserWithLdap(userIdentity);
        for (Role role : roles) {
            table.merge(role.getGlobalPrivTable());
        }
        return table;
    }

    private CatalogPrivTable getUserCtlPrivTable(UserIdentity userIdentity) {
        CatalogPrivTable table = new CatalogPrivTable();
        Set<Role> roles = getRolesByUserWithLdap(userIdentity);
        for (Role role : roles) {
            table.merge(role.getCatalogPrivTable());
        }
        return table;
    }

    private DbPrivTable getUserDbPrivTable(UserIdentity userIdentity) {
        DbPrivTable table = new DbPrivTable();
        Set<Role> roles = getRolesByUserWithLdap(userIdentity);
        for (Role role : roles) {
            table.merge(role.getDbPrivTable());
        }
        return table;
    }

    private TablePrivTable getUserTblPrivTable(UserIdentity userIdentity) {
        TablePrivTable table = new TablePrivTable();
        Set<Role> roles = getRolesByUserWithLdap(userIdentity);
        for (Role role : roles) {
            table.merge(role.getTablePrivTable());
        }
        return table;
    }

    private Map<ColPrivilegeKey, Set<String>> getUserColPrivMap(UserIdentity userIdentity) {
        Map<ColPrivilegeKey, Set<String>> colPrivMap = Maps.newHashMap();
        Set<Role> roles = getRolesByUserWithLdap(userIdentity);
        for (Role role : roles) {
            Role.mergeColPrivMap(colPrivMap, role.getColPrivMap());
        }
        return colPrivMap;
    }


    private ResourcePrivTable getUserResourcePrivTable(UserIdentity userIdentity) {
        ResourcePrivTable table = new ResourcePrivTable();
        Set<Role> roles = getRolesByUserWithLdap(userIdentity);
        for (Role role : roles) {
            table.merge(role.getResourcePrivTable());
        }
        return table;
    }

    private WorkloadGroupPrivTable getUserWorkloadGroupPrivTable(UserIdentity userIdentity) {
        WorkloadGroupPrivTable table = new WorkloadGroupPrivTable();
        Set<Role> roles = getRolesByUserWithLdap(userIdentity);
        for (Role role : roles) {
            table.merge(role.getWorkloadGroupPrivTable());
        }
        return table;
    }

    public List<List<String>> getUserProperties(String qualifiedUser) {
        readLock();
        try {
            return propertyMgr.fetchUserProperty(qualifiedUser);
        } catch (AnalysisException e) {
            return Lists.newArrayList();
        } finally {
            readUnlock();
        }
    }

    private void initUser() {
        try {
            UserIdentity rootUser = new UserIdentity(ROOT_USER, "%");
            rootUser.setIsAnalyzed();
            createUserInternal(rootUser, Role.OPERATOR_ROLE, new byte[0],
                    false /* ignore if exists */, PasswordOptions.UNSET_OPTION,
                    "ROOT", ROOT_USER, true /* is replay */);
            UserIdentity adminUser = new UserIdentity(ADMIN_USER, "%");
            adminUser.setIsAnalyzed();
            createUserInternal(adminUser, Role.ADMIN_ROLE, new byte[0],
                    false /* ignore if exists */, PasswordOptions.UNSET_OPTION,
                    "ADMIN", ADMIN_USER, true /* is replay */);
        } catch (DdlException e) {
            LOG.error("should not happened", e);
        }
    }

    public static byte[] parseInitialRootPassword(String initialRootPassword) throws AnalysisException {
        if (StringUtils.isEmpty(initialRootPassword)) {
            return new byte[0];
        }
        try {
            return MysqlPassword.checkPassword(initialRootPassword);
        } catch (AnalysisException e) {
            // The configured value can be plaintext. Never include it in errors or exception causes.
            throw new AnalysisException("initial_root_password must be a two-stage SHA-1 hash");
        }
    }

    public void setInitialRootPassword(String initialRootPassword) throws DdlException {
        if (StringUtils.isEmpty(initialRootPassword)) {
            return;
        }
        writeLock();
        try {
            if (!hasEmptyPassword(UserIdentity.ROOT)) {
                return;
            }
            byte[] scramble;
            try {
                scramble = parseInitialRootPassword(initialRootPassword);
            } catch (AnalysisException e) {
                // Invalid input may be plaintext: preserve neither the value nor its original exception.
                throw new DdlException("initial_root_password must be a two-stage SHA-1 hash");
            }
            setPasswordInternal(UserIdentity.ROOT, scramble, null, true, false, false);
        } finally {
            writeUnlock();
        }
    }

    public boolean hasEmptyPassword(UserIdentity identity) {
        readLock();
        try {
            User user = Preconditions.checkNotNull(userManager.getUserByUserIdentity(identity),
                    "Missing account: %s", identity);
            return user.getPassword().getPassword().length == 0;
        } finally {
            readUnlock();
        }
    }

    public void afterPasswordChange(ConnectContext ctx, UserIdentity identity, byte[] password) {
        if (!identity.equals(ctx.getCurrentUserIdentity())) {
            return;
        }
        if (password != null && password.length != 0) {
            ctx.setPasswordResetRequired(false);
        }
        if (!identity.equals(UserIdentity.ROOT) || !hasEmptyPassword(UserIdentity.ADMIN)) {
            return;
        }
        String message = "admin has no password and the legacy empty-password login policy is enabled. ";
        if (isSecureInitialization() && !Config.allow_empty_password_for_root_admin) {
            message = "admin has no password and cannot log in with a password. ";
            if (Config.skip_localhost_auth_check) {
                message = "admin has no password; local recovery login is enabled. ";
            }
        }
        ctx.getState().setOk(0, 0, message + "Run ALTER USER 'admin' IDENTIFIED BY '...' if you need it.");
    }

    public void logBootstrapAuthenticationState() {
        if (Config.allow_empty_password_for_root_admin) {
            logAuthenticationWarning("allow_empty_password_for_root_admin is enabled; intended only for tests");
        }
        if (Config.skip_localhost_auth_check) {
            logAuthenticationWarning("skip_localhost_auth_check is enabled; "
                    + "local root/admin password checks are skipped");
        }
        for (UserIdentity identity : List.of(UserIdentity.ROOT, UserIdentity.ADMIN)) {
            if (!hasEmptyPassword(identity)) {
                continue;
            }
            String name = identity.getQualifiedUser();
            if (!isSecureInitialization() || Config.allow_empty_password_for_root_admin) {
                logAuthenticationWarning("user '" + name + "' has an empty password and accepts password logins "
                        + "from any host unless locked");
                continue;
            }
            if (Config.skip_localhost_auth_check) {
                logAuthenticationWarning("user '" + name + "' has an empty password; local MySQL recovery is enabled");
                continue;
            }
            if (identity.equals(UserIdentity.ROOT)) {
                logAuthenticationWarning("root has no password; only local MySQL bootstrap login is allowed "
                        + "until one is set");
                continue;
            }
            LOG.info("admin has no password and cannot authenticate with it; root can enable admin with ALTER USER");
        }
    }

    private void logAuthenticationWarning(String message) {
        LOG.warn("SECURITY WARNING: {}", message);
        org.apache.doris.common.LogUtils.stdout("SECURITY WARNING: " + message);
    }

    public List<List<String>> getRoleInfo() {
        readLock();
        try {
            List<List<String>> results = Lists.newArrayList();
            roleManager.getRoleInfo(results);
            return results;
        } finally {
            readUnlock();
        }
    }

    // Used for creating table_privileges table in information_schema.
    public void getTablePrivStatus(List<TPrivilegeStatus> tblPrivResult, UserIdentity currentUser) {
        readLock();
        try {
            Map<String, List<User>> nameToUsers = userManager.getNameToUsers();
            for (List<User> users : nameToUsers.values()) {
                for (User user : users) {
                    if (!user.isSetByDomainResolver()) {
                        TablePrivTable tablePrivTable = getUserTblPrivTable(user.getUserIdentity());
                        if (tablePrivTable.isEmpty()) {
                            continue;
                        }
                        for (PrivEntry entry : tablePrivTable.getEntries()) {
                            TablePrivEntry tablePrivEntry = (TablePrivEntry) entry;
                            String dbName = tablePrivEntry.getOrigDb();
                            String tblName = tablePrivEntry.getOrigTbl();
                            // Don't show privileges in information_schema
                            if (InfoSchemaDb.DATABASE_NAME.equals(dbName)
                                    || !checkTblPriv(currentUser, DEFAULT_CATALOG, tablePrivEntry.getOrigDb(), tblName,
                                    PrivPredicate.SHOW)) {
                                continue;
                            }

                            String grantee = new String("\'")
                                    .concat(user.getUserIdentity().getQualifiedUser())
                                    .concat("\'@\'").concat(user.getUserIdentity().getHost()).concat("\'");
                            String isGrantable = tablePrivEntry.getPrivSet().get(2) ? "YES" : "NO"; // GRANT_PRIV
                            for (Privilege priv : tablePrivEntry.getPrivSet().toPrivilegeList()) {
                                if (!Privilege.privInDorisToMysql.containsKey(priv)) {
                                    continue;
                                }
                                TPrivilegeStatus status = new TPrivilegeStatus();
                                status.setTableName(tblName);
                                status.setPrivilegeType(Privilege.privInDorisToMysql.get(priv));
                                status.setGrantee(grantee);
                                status.setSchema(dbName);
                                status.setIsGrantable(isGrantable);
                                tblPrivResult.add(status);
                            }
                        }

                    }
                }
            }

        } finally {
            readUnlock();
        }
    }

    // Used for creating schema_privileges table in information_schema.
    public void getSchemaPrivStatus(List<TPrivilegeStatus> dbPrivResult, UserIdentity currentUser) {
        readLock();
        try {
            Map<String, List<User>> nameToUsers = userManager.getNameToUsers();
            for (List<User> users : nameToUsers.values()) {
                for (User user : users) {
                    if (!user.isSetByDomainResolver()) {
                        DbPrivTable dbPrivTable = getUserDbPrivTable(user.getUserIdentity());
                        if (dbPrivTable.isEmpty()) {
                            continue;
                        }
                        for (PrivEntry entry : dbPrivTable.getEntries()) {
                            DbPrivEntry dbPrivEntry = (DbPrivEntry) entry;
                            String origDb = dbPrivEntry.getOrigDb();
                            String dbName = dbPrivEntry.getOrigDb();
                            // Don't show privileges in information_schema
                            if (InfoSchemaDb.DATABASE_NAME.equals(dbName)
                                    || !checkDbPriv(currentUser, InternalCatalog.INTERNAL_CATALOG_NAME, origDb,
                                    PrivPredicate.SHOW)) {
                                continue;
                            }

                            String grantee = new String("\'")
                                    .concat(user.getUserIdentity().getQualifiedUser())
                                    .concat("\'@\'").concat(user.getUserIdentity().getHost()).concat("\'");
                            String isGrantable = dbPrivEntry.getPrivSet().get(2) ? "YES" : "NO"; // GRANT_PRIV
                            for (Privilege priv : dbPrivEntry.getPrivSet().toPrivilegeList()) {
                                if (!Privilege.privInDorisToMysql.containsKey(priv)) {
                                    continue;
                                }
                                TPrivilegeStatus status = new TPrivilegeStatus();
                                status.setPrivilegeType(Privilege.privInDorisToMysql.get(priv));
                                status.setGrantee(grantee);
                                status.setSchema(dbName);
                                status.setIsGrantable(isGrantable);
                                dbPrivResult.add(status);
                            }
                        }

                    }
                }
            }

        } finally {
            readUnlock();
        }
    }

    // Used for creating user_privileges table in information_schema.
    public void getGlobalPrivStatus(List<TPrivilegeStatus> userPrivResult, UserIdentity currentUser) {
        readLock();
        try {
            if (!checkGlobalPriv(currentUser, PrivPredicate.SHOW)) {
                return;
            }
            Map<String, List<User>> nameToUsers = userManager.getNameToUsers();
            for (List<User> users : nameToUsers.values()) {
                for (User user : users) {
                    if (!user.isSetByDomainResolver()) {
                        GlobalPrivTable userGlobalPrivTable = getUserGlobalPrivTable(user.getUserIdentity());
                        if (userGlobalPrivTable.isEmpty()) {
                            continue;
                        }
                        PrivEntry privEntry = userGlobalPrivTable.entries.get(0);
                        if (privEntry.getPrivSet().isEmpty()) {
                            continue;
                        }
                        String grantee = new String("\'")
                                .concat(user.getUserIdentity().getQualifiedUser())
                                .concat("\'@\'").concat(user.getUserIdentity().getHost()).concat("\'");
                        String isGrantable = privEntry.getPrivSet().get(2) ? "YES" : "NO"; // GRANT_PRIV
                        for (Privilege globalPriv : privEntry.getPrivSet().toPrivilegeList()) {
                            if (globalPriv == Privilege.ADMIN_PRIV) {
                                // ADMIN_PRIV includes all privileges of table and resource.
                                for (String priv : Privilege.privInDorisToMysql.values()) {
                                    TPrivilegeStatus status = new TPrivilegeStatus();
                                    status.setPrivilegeType(priv);
                                    status.setGrantee(grantee);
                                    status.setIsGrantable("YES");
                                    userPrivResult.add(status);
                                }
                                break;
                            }
                            if (!Privilege.privInDorisToMysql.containsKey(globalPriv)) {
                                continue;
                            }
                            TPrivilegeStatus status = new TPrivilegeStatus();
                            status.setPrivilegeType(Privilege.privInDorisToMysql.get(globalPriv));
                            status.setGrantee(grantee);
                            status.setIsGrantable(isGrantable);
                            userPrivResult.add(status);
                        }
                    }
                }
            }
        } finally {
            readUnlock();
        }
    }

    public List<List<String>> getPasswdPolicyInfo(UserIdentity userIdent) {
        return passwdPolicyManager.getPolicyInfo(userIdent);
    }

    public void alterUser(AlterUserInfo info) throws DdlException {
        AuthenticationIntegrationMgr integrations = Env.getCurrentEnv().getAuthenticationIntegrationMgr();
        integrations.readLock();
        try {
            String integration = info.getAuthIntegration();
            String identity = integration == null ? null : normalizeAuthenticationBinding(info.getUserIdent(),
                    integration, info.getAuthIdentity(), info.getPasswordOptions());
            byte[] password = integration == null ? info.getPassword() : newBoundPassword();
            alterUserInternal(info.isIfExist(), info.getOpType(), info.getUserIdent(), password, null,
                    info.getPasswordOptions(), info.getComment(), info.isRetainCurrentPassword(), false,
                    integration, identity);
        } finally {
            integrations.readUnlock();
        }
    }

    public void replayAlterUser(AlterUserOperationLog log) {
        try {
            // A DISCARD OLD PASSWORD entry carries op = SET_PASSWORD_POLICY
            // (a no-op for pre-feature binaries) plus the discard marker; the
            // marker decides what this binary replays.
            AlterUserOpType opType = log.isDiscardOldPassword() ? AlterUserOpType.DISCARD_OLD_PASSWORD : log.getOp();
            // retainCurrent is always false here: the SET_PASSWORD
            // branch (the only one it applies to) journals via
            // logSetPassword/PrivInfo, which carries the flag itself.
            alterUserInternal(true, opType, log.getUserIdent(), log.getPassword(), log.getRole(),
                    log.getPasswordOptions(), log.getComment(), true);
        } catch (DdlException e) {
            LOG.error("should not happen", e);
        }
    }

    private void alterUserInternal(boolean ifExists, AlterUserOpType opType, UserIdentity userIdent, byte[] password,
                                   String role, PasswordOptions passwordOptions, String comment,
                                   boolean isReplay) throws DdlException {
        alterUserInternal(ifExists, opType, userIdent, password, role, passwordOptions, comment,
                false /* retain current password */, isReplay, null, null);
    }

    private void alterUserInternal(boolean ifExists, AlterUserOpType opType, UserIdentity userIdent, byte[] password,
            String role, PasswordOptions passwordOptions, String comment, boolean retainCurrent,
            boolean isReplay, String authIntegration, String authIdentity) throws DdlException {
        writeLock();
        try {
            if (!doesUserExist(userIdent)) {
                if (ifExists) {
                    return;
                }
                throw new DdlException("User " + userIdent + " does not exist");
            }
            switch (opType) {
                case SET_PASSWORD:
                    setPasswordInternal(userIdent, password, null, false, false, retainCurrent, isReplay,
                            true, authIntegration, authIdentity);
                    if (!isReplay && authIntegration != null && ConnectContext.get() != null) {
                        ConnectContext.get().getState().setOk(0, 1,
                                "Local password policies and password history cleared");
                    }
                    break;
                case DISCARD_OLD_PASSWORD:
                    // MySQL-compatible "ALTER USER ... DISCARD OLD PASSWORD":
                    // drop the retained secondary password and immediately
                    // refresh a domain account's resolved-IP entries under the
                    // same Auth write lock. Journals its own
                    // OP_ALTER_USER entry (see discardOldPasswordInternal).
                    discardOldPasswordInternal(userIdent, isReplay);
                    break;
                case SET_ROLE:
                    setRoleToUser(userIdent, role);
                    break;
                case SET_PASSWORD_POLICY:
                    if (!isReplay && isAuthenticationBound(userIdent)) {
                        throw new DdlException("Password policies are not supported for authentication-bound users");
                    }
                    passwdPolicyManager.updatePolicy(userIdent, null, passwordOptions);
                    break;
                case LOCK_ACCOUNT:
                    // MySQL-compatible ALTER USER ... ACCOUNT_LOCK: refuses the account's own logins
                    // from now on (persisted + journaled). Not a session check: existing sessions are
                    // unaffected, as in MySQL.
                    passwdPolicyManager.lockUser(userIdent);
                    break;
                case UNLOCK_ACCOUNT:
                    passwdPolicyManager.unlockUser(userIdent);
                    break;
                case MODIFY_COMMENT:
                    modifyComment(userIdent, comment);
                    break;
                case SET_TLS_REQUIRE:
                    updateUserTlsRequirements(userIdent);
                    break;
                default:
                    throw new DdlException("Unknown alter user operation type: " + opType.name());
            }
            if (userIdent.isDomain() && (opType == AlterUserOpType.LOCK_ACCOUNT
                    || opType == AlterUserOpType.UNLOCK_ACCOUNT)) {
                userManager.refreshAuthenticationBinding(userIdent);
            }
            if (opType != AlterUserOpType.SET_PASSWORD && opType != AlterUserOpType.DISCARD_OLD_PASSWORD
                    && !isReplay) {
                // For SET_PASSWORD:
                //      the edit log is wrote in "setPasswordInternal"
                // For DISCARD_OLD_PASSWORD:
                //      the edit log is wrote in "discardOldPasswordInternal"
                //      (a no-op carrier for pre-feature binaries)
                AlterUserOperationLog log = new AlterUserOperationLog(opType, userIdent, password, role,
                        passwordOptions, comment);
                Env.getCurrentEnv().getEditLog().logAlterUser(log);
            }
        } finally {
            writeUnlock();
        }
    }

    // tmp for current user can only has one role
    private void setRoleToUser(UserIdentity userIdent, String role) throws DdlException {
        // 1. check if role exist
        Role newRole = roleManager.getRole(role);
        if (newRole == null) {
            throw new DdlException("Role " + role + " does not exist");
        }
        userRoleManager.dropUser(userIdent);
        userRoleManager.addUserRole(userIdent, role);
        userRoleManager.addUserRole(userIdent, roleManager.getUserDefaultRoleName(userIdent));
    }

    private void updateUserTlsRequirements(UserIdentity userIdent) throws DdlException {
        User user = userManager.getUserByUserIdentity(userIdent);
        if (user == null) {
            throw new DdlException("user: " + userIdent + " does not exist");
        }
        user.setUserIdentity(userIdent);
        if (userIdent.isDomain()) {
            userManager.refreshAuthenticationBinding(userIdent);
        }
    }

    private void modifyComment(UserIdentity userIdent, String comment) throws DdlException {
        User user = userManager.getUserByUserIdentity(userIdent);
        if (user == null) {
            throw new DdlException("UserIdentity " + userIdent + " does not exist");
        }
        user.setComment(comment);
    }

    public Set<String> getAllUser() {
        return userManager.getNameToUsers().keySet();
    }

    /**
     * This is a bug that if created a normal user and grant it with ADMIN_PRIV/RESOURCE_PRIV/NODE_PRIV
     * before v1.2, and then upgrade to v1.2, these privileges will be set in catalog level, but it should be
     * in global level.
     * This method will rectify this bug. And it's logic is same with userPrivTable.degradeToInternalCatalogPriv(),
     * but userPrivTable.degradeToInternalCatalogPriv() only handle the info in images, not in edit log.
     * This rectifyPrivs() will be called after image and edit log replayed.
     * So it will rectify the bug in both images and edit log.
     */
    public void rectifyPrivs() {
        roleManager.rectifyPrivs();
    }

    @Override
    public void write(DataOutput out) throws IOException {
        // role manager must be first, because role should be exist before any user
        roleManager.write(out);
        userManager.write(out);
        userRoleManager.write(out);
        propertyMgr.write(out);
        ldapInfo.write(out);
        passwdPolicyManager.write(out);
    }

    public void readFields(DataInput in) throws IOException {
        roleManager = RoleManager.read(in);
        userManager = UserManager.read(in);
        userRoleManager = UserRoleManager.read(in);
        propertyMgr = UserPropertyMgr.read(in);
        ldapInfo = LdapInfo.read(in);

        if (userManager.getNameToUsers().isEmpty()) {
            // init root and admin user
            initUser();
        }
        passwdPolicyManager = PasswordPolicyManager.read(in);
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(userManager).append("\n");
        sb.append(userRoleManager).append("\n");
        sb.append(roleManager).append("\n");
        sb.append(propertyMgr).append("\n");
        sb.append(ldapInfo).append("\n");
        return sb.toString();
    }

    // ====== BEGIN CLOUD ======
    public List<String> getCloudClusterUsers(String clusterName) {
        return propertyMgr.getCloudClusterUsers(userManager.getAllUsers(), clusterName);
    }

    public Set<String> getAllUsers() {
        return userManager.getAllUsers();
    }

    public String getUserId(String userName) {
        return userManager.getUserId(userName);
    }

    // just for ut
    public UserManager getUserManager() {
        return userManager;
    }

    public String getDefaultCloudCluster(String user) {
        String cluster = "";
        readLock();
        try {
            cluster = propertyMgr.getDefaultCloudCluster(user);
        } catch (DdlException e) {
            LOG.warn("cant get default cloud cluster , user {}", user);
        } finally {
            readUnlock();
        }
        return cluster;
    }
    // ====== END CLOUD ======

    // for mysql.user table
    public List<List<String>> getAllUserInfo(UserIdentity currentUser) {
        // Only role administrators (ADMIN_PRIV or GRANT_PRIV) may see every account. A
        // non-privileged user may only see their own account, so that mysql.user does not
        // leak the cluster's account list and privilege topology to arbitrary users.
        boolean canSeeAll = currentUser != null
                && Env.getCurrentEnv().getAccessManager().checkGlobalPriv(currentUser, PrivPredicate.GRANT);
        List<List<String>> userInfos = Lists.newArrayList();
        readLock();
        try {
            Map<String, List<User>> nameToUsers = userManager.getNameToUsers();
            for (List<User> users : nameToUsers.values()) {
                for (User user : users) {
                    if (!user.isSetByDomainResolver()) {
                        UserIdentity userIdent = user.getUserIdentity();
                        // A non-privileged caller may only see its own account. user@hostA and
                        // user@hostB are distinct accounts with independent privileges, so match the
                        // exact identity (name and host) rather than the name alone; otherwise another
                        // same-named account's host and privilege state would leak. The caller identity
                        // carried here is ConnectContext.currentUserIdentity, i.e. the account
                        // definition that authentication resolved to (a domain account resolves back to
                        // its user@['domain'] identity), so this still matches the caller's own row.
                        if (!canSeeAll && (currentUser == null || !userIdent.equals(currentUser))) {
                            continue;
                        }
                        List<String> userInfo = Lists.newArrayList(Collections.nCopies(32, ""));
                        userInfo.set(0, userIdent.getHost());
                        userInfo.set(1, userIdent.getQualifiedUser());
                        for (int i = 2; i <= 13; i++) {
                            userInfo.set(i, "N");
                        }

                        PrivTable privTable = getUserGlobalPrivTable(userIdent);
                        if (!privTable.entries.isEmpty()) {
                            PrivEntry privEntry = privTable.entries.get(0);
                            if (!privEntry.getPrivSet().isEmpty()) {
                                boolean isAdmin = false;
                                for (Privilege globalPriv : privEntry.getPrivSet().toPrivilegeList()) {
                                    switch (globalPriv) {
                                        case NODE_PRIV:
                                            userInfo.set(2, "Y");
                                            break;
                                        case ADMIN_PRIV:
                                            isAdmin = true;
                                            userInfo.set(3, "Y");
                                            break;
                                        case GRANT_PRIV:
                                            userInfo.set(4, "Y");
                                            break;
                                        case SELECT_PRIV:
                                            userInfo.set(5, "Y");
                                            break;
                                        case LOAD_PRIV:
                                            userInfo.set(6, "Y");
                                            break;
                                        case ALTER_PRIV:
                                            userInfo.set(7, "Y");
                                            break;
                                        case CREATE_PRIV:
                                            userInfo.set(8, "Y");
                                            break;
                                        case DROP_PRIV:
                                            userInfo.set(9, "Y");
                                            break;
                                        case USAGE_PRIV:
                                            userInfo.set(10, "Y");
                                            break;
                                        case SHOW_VIEW_PRIV:
                                            userInfo.set(11, "Y");
                                            break;
                                        case CLUSTER_USAGE_PRIV:
                                            userInfo.set(12, "Y");
                                            break;
                                        case STAGE_USAGE_PRIV:
                                            userInfo.set(13, "Y");
                                            break;
                                        default:
                                            break;
                                    }
                                }

                                // If the user is admin, set all permissions to 'Y' except Node_priv
                                if (isAdmin) {
                                    for (int i = 4; i <= 13; i++) {
                                        userInfo.set(i, "Y");
                                    }
                                }
                            }
                        }

                        // Set password policy info
                        userInfo.set(21, String.valueOf(getMaxConn(userIdent.getQualifiedUser())));
                        List<List<String>> passWordPolicyInfo = getPasswdPolicyInfo(userIdent);
                        if (passWordPolicyInfo.size() == 8) {
                            for (int i = 0; i < passWordPolicyInfo.size(); i++) {
                                userInfo.set(24 + i, passWordPolicyInfo.get(i).get(1));
                            }
                        }
                        // Never expose password-derived material through mysql.user. The
                        // authentication_string hash and the password_policy.history_passwords
                        // digests are always masked, for every caller and even when empty, so no
                        // secret material (or its presence/absence) leaks.
                        userInfo.set(22, Strings.nullToEmpty(user.getAuthIntegration()));
                        userInfo.set(23, user.isAuthenticationBound()
                                ? Strings.nullToEmpty(user.getAuthIdentity()) : PASSWORD_MASK);
                        userInfo.set(27, PASSWORD_MASK);
                        userInfos.add(userInfo);
                    }
                }
            }
        } finally {
            readUnlock();
        }
        return userInfos;
    }
}
