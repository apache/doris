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
import org.apache.doris.catalog.InfoSchemaDb;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.LdapConfig;
import org.apache.doris.mysql.authenticate.AuthenticateType;
import org.apache.doris.mysql.privilege.Auth;
import org.apache.doris.mysql.privilege.PrivBitSet;
import org.apache.doris.mysql.privilege.Privilege;
import org.apache.doris.mysql.privilege.Role;

import com.google.common.base.Strings;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Encapsulates LDAP service interfaces and caches user LDAP information.
 */
public class LdapManager {
    private static final Logger LOG = LogManager.getLogger(LdapManager.class);

    public static final String LDAP_DEFAULT_ROLE = "ldapDefaultRole";

    private final LdapClient ldapClient = new LdapClient();

    private final Map<String, LdapUserInfo> ldapUserInfoCache = Maps.newHashMap();

    private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();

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

    private volatile long lastTimestamp = System.currentTimeMillis();

    // If the user exists in LDAP, the LDAP information of the user is returned; otherwise, null is returned.
    public LdapUserInfo getUserInfo(String fullName) {
        if (!checkParam(fullName)) {
            return null;
        }
        long start = System.currentTimeMillis();
        LdapUserInfo ldapUserInfo = getUserInfoFromCache(fullName);
        if (ldapUserInfo != null && !ldapUserInfo.checkTimeout()) {
            long elapsed = System.currentTimeMillis() - start;
            if (LOG.isDebugEnabled()) {
                LOG.debug("LdapManager.getUserInfo: user={}, cacheHit=true, elapsed={}ms",
                        fullName, elapsed);
            }
            return ldapUserInfo;
        }
        try {
            LdapUserInfo result = getUserInfoAndUpdateCache(fullName);
            long elapsed = System.currentTimeMillis() - start;
            if (LOG.isDebugEnabled()) {
                LOG.debug("LdapManager.getUserInfo: user={}, cacheHit=false, elapsed={}ms",
                        fullName, elapsed);
            }
            return result;
        } catch (DdlException e) {
            long elapsed = System.currentTimeMillis() - start;
            LOG.warn("LdapManager.getUserInfo failed: user={}, elapsed={}ms",
                    fullName, elapsed, e);
            return null;
        }
    }

    public boolean doesUserExist(String fullName) {
        if (!checkParam(fullName)) {
            return false;
        }
        long start = System.currentTimeMillis();
        LdapUserInfo info = getUserInfo(fullName);
        boolean exists = !Objects.isNull(info) && info.isExists();
        long elapsed = System.currentTimeMillis() - start;
        if (LOG.isDebugEnabled()) {
            LOG.debug("LdapManager.doesUserExist: user={}, exists={}, elapsed={}ms",
                    fullName, exists, elapsed);
        }
        return exists;
    }

    public boolean checkUserPasswd(String fullName, String passwd) {
        long start = System.currentTimeMillis();
        String userName = fullName;
        if (AuthenticateType.getAuthTypeConfig() != AuthenticateType.LDAP || Strings.isNullOrEmpty(userName)
                || Objects.isNull(passwd)) {
            return false;
        }

        // Reject an empty password here, before the cached-password comparison and the LDAP bind
        // below: an empty password would otherwise reach the server as an unauthenticated bind,
        // which LDAP reports as success. Opt out with ldap_allow_empty_pass = true.
        if (passwd.isEmpty() && !LdapConfig.ldap_allow_empty_pass) {
            LOG.warn("Rejected LDAP login with empty password, user={}, ldapAllowEmptyPass=false", fullName);
            return false;
        }

        LdapUserInfo ldapUserInfo = getUserInfo(fullName);
        if (Objects.isNull(ldapUserInfo) || !ldapUserInfo.isExists()) {
            long elapsed = System.currentTimeMillis() - start;
            if (LOG.isDebugEnabled()) {
                LOG.debug("LdapManager.checkUserPasswd: user={}, result=user_not_found, elapsed={}ms",
                        fullName, elapsed);
            }
            return false;
        }

        if (ldapUserInfo.isSetPasswd() && ldapUserInfo.getPasswd().equals(passwd)) {
            long elapsed = System.currentTimeMillis() - start;
            if (LOG.isDebugEnabled()) {
                LOG.debug("LdapManager.checkUserPasswd: user={}, result=cached_passwd_match, elapsed={}ms",
                        fullName, elapsed);
            }
            return true;
        }
        boolean isRightPasswd = ldapClient.checkPassword(userName, passwd);
        long elapsed = System.currentTimeMillis() - start;
        if (LOG.isDebugEnabled()) {
            LOG.debug("LdapManager.checkUserPasswd: user={}, result={}, elapsed={}ms",
                    fullName, isRightPasswd ? "ldap_auth_ok" : "ldap_auth_fail", elapsed);
        }
        if (!isRightPasswd) {
            return false;
        }
        updatePasswd(ldapUserInfo, passwd);
        return true;
    }

    public boolean checkUserPasswd(String fullName, String passwd, String remoteIp, List<UserIdentity> currentUser) {
        if (checkUserPasswd(fullName, passwd)) {
            currentUser.addAll(Env.getCurrentEnv().getAuth().getUserIdentityForLdap(fullName, remoteIp));
            return true;
        }
        return false;
    }

    public Set<Role> getUserRoles(String fullName) {
        long start = System.currentTimeMillis();
        LdapUserInfo info = getUserInfo(fullName);
        if (info == null || !info.isExists()) {
            return Collections.emptySet();
        }
        Set<Role> roles = Sets.newHashSet(info.getDefaultRole());
        if (!info.getRoleNames().isEmpty()) {
            // Only current Doris roles can contribute privileges, even when the LDAP cache hits.
            Auth auth = Env.getCurrentEnv().getAuth();
            for (String roleName : info.getRoleNames()) {
                Role role = auth.getRoleByName(roleName);
                if (role != null) {
                    roles.add(role);
                }
            }
        }
        long elapsed = System.currentTimeMillis() - start;
        if (LOG.isDebugEnabled()) {
            LOG.debug("LdapManager.getUserRoles: user={}, roles={}, elapsed={}ms",
                    fullName, roles.size(), elapsed);
        }
        return roles;
    }

    private boolean checkParam(String fullName) {
        return AuthenticateType.getAuthTypeConfig() == AuthenticateType.LDAP
                && !Strings.isNullOrEmpty(fullName)
                && !fullName.equalsIgnoreCase(Auth.ROOT_USER) && !fullName.equalsIgnoreCase(Auth.ADMIN_USER);
    }

    private LdapUserInfo getUserInfoAndUpdateCache(String fulName) throws DdlException {
        String userName = fulName;
        if (Strings.isNullOrEmpty(userName)) {
            return null;
        } else if (!ldapClient.doesUserExist(userName)) {
            return makeUserNotExists(fulName);
        }
        checkTimeoutCleanCache();

        Set<String> roleNames = getLdapGroupRoleNames(userName);
        Role defaultRole = new Role(LDAP_DEFAULT_ROLE);
        grantDefaultPrivToTempUser(defaultRole);
        LdapUserInfo ldapUserInfo = new LdapUserInfo(fulName, roleNames, defaultRole);
        writeLock();
        try {
            ldapUserInfoCache.put(ldapUserInfo.getUserName(), ldapUserInfo);
        } finally {
            writeUnlock();
        }
        return ldapUserInfo;
    }

    private void updatePasswd(LdapUserInfo ldapUserInfo, String passwd) {
        LdapUserInfo newLdapUserInfo = ldapUserInfo.cloneWithPasswd(passwd);
        writeLock();
        try {
            ldapUserInfoCache.put(newLdapUserInfo.getUserName(), newLdapUserInfo);
        } finally {
            writeUnlock();
        }
    }

    private LdapUserInfo makeUserNotExists(String fullName) {
        writeLock();
        try {
            return ldapUserInfoCache.put(fullName, new LdapUserInfo(fullName));
        } finally {
            writeUnlock();
        }
    }

    private void checkTimeoutCleanCache() {
        long tempTimestamp = System.currentTimeMillis() - LdapConfig.ldap_cache_timeout_day * 24 * 60 * 60 * 1000;
        if (lastTimestamp < tempTimestamp) {
            writeLock();
            try {
                if (lastTimestamp < tempTimestamp) {
                    ldapUserInfoCache.clear();
                    lastTimestamp = System.currentTimeMillis();
                }
            } finally {
                writeUnlock();
            }
        }
    }

    private LdapUserInfo getUserInfoFromCache(String fullName) {
        readLock();
        try {
            return ldapUserInfoCache.get(fullName);
        } finally {
            readUnlock();
        }
    }

    /**
     * Step1: get ldap groups from ldap server;
     * Step2: get roles by ldap groups;
     */
    private Set<String> getLdapGroupRoleNames(String userName) {
        // get user ldap group. the ldap group name should be the same as the doris role name
        List<String> ldapGroups = ldapClient.getGroups(userName);
        Set<String> roleNames = Sets.newHashSet();
        addExistingRoles(roleNames, ldapGroups, false);
        addExistingRoles(roleNames, Arrays.asList(LdapConfig.ldap_default_roles), true);
        if (LOG.isDebugEnabled()) {
            LOG.debug("get user:{} ldap groups:{} and doris roles:{}", userName, ldapGroups, roleNames);
        }

        return roleNames;
    }

    private void addExistingRoles(Set<String> roleNames, Iterable<String> candidateNames, boolean warnIfMissing) {
        Auth auth = null;
        for (String roleName : candidateNames) {
            if (Strings.isNullOrEmpty(roleName)) {
                continue;
            }
            String qualifiedRole = roleName.trim();
            if (Strings.isNullOrEmpty(qualifiedRole)) {
                continue;
            }
            if (auth == null) {
                auth = Env.getCurrentEnv().getAuth();
            }
            if (auth.doesRoleExist(qualifiedRole)) {
                roleNames.add(qualifiedRole);
            } else if (warnIfMissing) {
                LOG.warn("LDAP default role {} does not exist in Doris, ignore it.", qualifiedRole);
            }
        }
    }

    public void refresh(boolean isAll, String fullName) {
        writeLock();
        try {
            if (isAll) {
                ldapUserInfoCache.clear();
                lastTimestamp = System.currentTimeMillis();
                LOG.info("refreshed all ldap info.");
            } else {
                ldapUserInfoCache.remove(fullName);
                LOG.info("refreshed ldap info for " + fullName);
            }
        } finally {
            writeUnlock();
        }
    }

    // Temporary user has information_schema 'Select_priv' priv by default.
    private static void grantDefaultPrivToTempUser(Role role) throws DdlException {
        TablePattern tblPattern = new TablePattern(InfoSchemaDb.DATABASE_NAME, "*");
        try {
            tblPattern.analyze();
        } catch (AnalysisException e) {
            LOG.warn("should not happen.", e);
        }
        Role newRole = new Role(role.getRoleName(), tblPattern, PrivBitSet.of(Privilege.SELECT_PRIV));
        role.merge(newRole);
    }
}
