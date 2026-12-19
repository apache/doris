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

package org.apache.doris.common.profile;

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Env;
import org.apache.doris.common.profile.ProfileManager.ProfileType;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.mysql.privilege.AccessControllerManager;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.trees.plans.commands.ShowCommand;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.ShowResultSet;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.List;
import java.util.stream.Collectors;

class ShowProfileAuthorizationTest {
    private static final String OWNER = "profile_owner";
    private static final String OTHER = "profile_other";
    private static final String OWN_SQL = "SELECT 'synthetic own profile'";
    private static final String OTHER_SQL = "SELECT 'synthetic other profile'";

    private ProfileManager profileManager;
    private ConnectContext owner;
    private ConnectContext admin;

    @BeforeEach
    void setUp() {
        profileManager = new ProfileManager();
        Env env = Mockito.mock(Env.class);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        Mockito.when(catalog.getName()).thenReturn(InternalCatalog.INTERNAL_CATALOG_NAME);
        Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
        AccessControllerManager accessManager = Mockito.mock(AccessControllerManager.class);
        Mockito.when(env.getAccessManager()).thenReturn(accessManager);
        owner = connectAs(env, OWNER);
        admin = connectAs(env, "profile_operator");
        Mockito.when(accessManager.checkGlobalPriv(admin, PrivPredicate.ADMIN)).thenReturn(true);
        for (ProfileType type : ProfileType.values()) {
            addProfile(type, "foreign-new", OTHER, OTHER_SQL, 50);
            addProfile(type, "ownerless", null, OTHER_SQL, 45);
            addProfile(type, "own-new", OWNER, OWN_SQL, 40);
            addProfile(type, "foreign-old", OTHER, OTHER_SQL, 30);
            addProfile(type, "own-old", OWNER, OWN_SQL, 20);
        }
    }

    @ParameterizedTest
    @EnumSource(ProfileType.class)
    void listsOnlyProfilesVisibleToTheCaller(ProfileType type) throws Exception {
        List<List<String>> ownerRows = showProfiles(owner, type, "");
        Assertions.assertEquals(List.of(id(type, "own-new"), id(type, "own-old")), ids(ownerRows));
        Assertions.assertEquals(OWN_SQL, sql(ownerRows.get(0)));
        List<List<String>> adminRows = showProfiles(admin, type, " '/'");
        Assertions.assertEquals(List.of(id(type, "foreign-new"), id(type, "ownerless"), id(type, "own-new"),
                id(type, "foreign-old"), id(type, "own-old")), ids(adminRows));
        Assertions.assertEquals(OTHER_SQL, sql(adminRows.get(0)));
    }

    @ParameterizedTest
    @EnumSource(ProfileType.class)
    void scopesDetailPathsToOneAuthorizedProfileOfTheRequestedType(ProfileType type) throws Exception {
        String ownPath = " '/" + id(type, "own-old") + "'";
        List<List<String>> ownRows = showProfiles(owner, type, ownPath);
        Assertions.assertEquals(List.of(id(type, "own-old")), ids(ownRows));
        Assertions.assertEquals(OWN_SQL, sql(ownRows.get(0)));
        String foreignPath = " '/" + id(type, "foreign-new") + "/0'";
        Assertions.assertTrue(showProfiles(owner, type, foreignPath).isEmpty());
        List<List<String>> adminRows = showProfiles(admin, type, foreignPath);
        Assertions.assertEquals(List.of(id(type, "foreign-new")), ids(adminRows));
        Assertions.assertEquals(OTHER_SQL, sql(adminRows.get(0)));
        Assertions.assertTrue(showProfiles(owner, type, " '/" + id(type, "ownerless") + "'").isEmpty());
        Assertions.assertTrue(showProfiles(owner, type, " '/missing'").isEmpty());
        Assertions.assertTrue(showProfiles(owner, type, " '//invalid'").isEmpty());
        ProfileType otherType = type == ProfileType.QUERY ? ProfileType.LOAD : ProfileType.QUERY;
        Assertions.assertTrue(showProfiles(admin, type, " '/" + id(otherType, "own-old") + "'").isEmpty());
        Assertions.assertTrue(showProfiles(owner, type, ownPath + " LIMIT 1 OFFSET 1").isEmpty());
    }

    @ParameterizedTest
    @EnumSource(ProfileType.class)
    void paginatesAuthorizedRows(ProfileType type) throws Exception {
        Assertions.assertEquals(List.of(id(type, "own-new")), ids(showProfiles(owner, type, " LIMIT 1")));
        Assertions.assertEquals(List.of(id(type, "own-old")), ids(showProfiles(owner, type, " LIMIT 1 OFFSET 1")));
        Assertions.assertEquals(List.of(id(type, "own-old")), ids(showProfiles(owner, type, " LIMIT 1, 1")));
        Assertions.assertTrue(showProfiles(owner, type, " LIMIT 0").isEmpty());
        Assertions.assertTrue(showProfiles(owner, type, " LIMIT 1 OFFSET " + Long.MAX_VALUE).isEmpty());
        Assertions.assertEquals(List.of(id(type, "foreign-new")), ids(showProfiles(admin, type, " LIMIT 1")));
    }

    private List<List<String>> showProfiles(ConnectContext ctx, ProfileType type, String suffix) throws Exception {
        String statement = "SHOW " + type.name() + " PROFILE" + suffix;
        ShowCommand command = (ShowCommand) new NereidsParser().parseSingle(statement);
        try (MockedStatic<ProfileManager> manager = Mockito.mockStatic(ProfileManager.class, invocation ->
                invocation.getMethod().getName().equals("getInstance")
                        ? profileManager : invocation.callRealMethod())) {
            ShowResultSet result = command.doRun(ctx, null);
            for (List<String> row : result.getResultRows()) {
                Assertions.assertEquals(result.getMetaData().getColumnCount(), row.size());
            }
            return result.getResultRows();
        }
    }

    private void addProfile(ProfileType type, String suffix, String user, String sql, long finishTime) {
        Profile profile = new Profile();
        SummaryProfile.SummaryBuilder summary = new SummaryProfile.SummaryBuilder()
                .profileId(id(type, suffix)).taskType(type.name()).sqlStatement(sql);
        if (user != null) {
            summary.user(user);
        }
        profile.getSummaryProfile().update(summary.build());
        profile.setQueryFinishTimestamp(finishTime);
        profileManager.pushProfile(profile);
    }

    private static ConnectContext connectAs(Env env, String user) {
        ConnectContext ctx = new ConnectContext();
        ctx.setEnv(env);
        ctx.setCurrentUserIdentity(UserIdentity.createAnalyzedUserIdentWithIp(user, "%"));
        return ctx;
    }

    private static String id(ProfileType type, String suffix) {
        return type.name() + "-" + suffix;
    }

    private static List<String> ids(List<List<String>> rows) {
        return rows.stream().map(row -> row.get(0)).collect(Collectors.toList());
    }

    private static String sql(List<String> row) {
        return row.get(SummaryProfile.SUMMARY_CAPTIONS.indexOf(SummaryProfile.SQL_STATEMENT));
    }
}
