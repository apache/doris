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

package org.apache.doris.httpv2.rest.manager;

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Env;
import org.apache.doris.common.Pair;
import org.apache.doris.common.proc.CurrentQueryStatisticsProcDir;
import org.apache.doris.common.profile.ProfileManager;
import org.apache.doris.common.profile.SummaryProfile;
import org.apache.doris.common.util.HttpURLUtil;
import org.apache.doris.common.util.QueryStatisticsFormatter;
import org.apache.doris.httpv2.client.InternalHttpClientProvider;
import org.apache.doris.httpv2.entity.ResponseBody;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.system.SystemInfoService.HostInfo;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.Lists;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.springframework.http.ResponseEntity;

import java.util.Collections;
import java.util.List;
import java.util.Map;

class QueryProfileActionTest {
    private QueryProfileAction action;
    private HttpServletRequest request;
    private HttpServletResponse response;

    @BeforeEach
    void setUp() {
        action = Mockito.spy(new QueryProfileAction());
        request = Mockito.mock(HttpServletRequest.class);
        response = Mockito.mock(HttpServletResponse.class);
        Mockito.doReturn(null).when(action).executeCheckPassword(request, response);
    }

    @AfterEach
    void tearDown() {
        ConnectContext.remove();
    }

    @ParameterizedTest
    @ValueSource(strings = {"alice", "Query", "root", "admin"})
    void filtersQueryInfoByOwnerBeforeFillingNode(String user) {
        setUser(user);
        List<String> own = profileRow(QueryProfileAction.PROFILE_TITLE_NAMES, "own-id", user);
        List<String> other = profileRow(QueryProfileAction.PROFILE_TITLE_NAMES, "other-id", "bob");
        List<String> load = profileRow(QueryProfileAction.PROFILE_TITLE_NAMES, "load-id", user);
        load.set(QueryProfileAction.PROFILE_TITLE_NAMES.indexOf(SummaryProfile.TASK_TYPE), "Load");
        ProfileManager manager = Mockito.mock(ProfileManager.class);
        Mockito.when(manager.getQueryInfoByColumnNameList(QueryProfileAction.PROFILE_TITLE_NAMES))
                .thenReturn(List.of(own, other, load));
        Env env = Mockito.mock(Env.class);
        Mockito.when(env.getSelfNode()).thenReturn(new HostInfo("127.0.0.1", 9010));
        try (MockedStatic<ProfileManager> managers = Mockito.mockStatic(ProfileManager.class);
                MockedStatic<Env> environments = Mockito.mockStatic(Env.class)) {
            managers.when(ProfileManager::getInstance).thenReturn(manager);
            environments.when(Env::getCurrentEnv).thenReturn(env);
            NodeAction.NodeInfo result = (NodeAction.NodeInfo) data(action.queryInfo(request, response,
                    null, null, false));
            Assertions.assertEquals(QueryProfileAction.QUERY_TITLE_NAMES, result.getColumnNames());
            boolean admin = user.equals("root") || user.equals("admin");
            Assertions.assertEquals(admin ? List.of(own, other) : List.of(own), result.getRows());
            Assertions.assertEquals("127.0.0.1:" + HttpURLUtil.getHttpPort(), own.get(1));
            Assertions.assertEquals(user, own.get(2));
            Assertions.assertEquals("select 'own-id'", own.get(4));

            NodeAction.NodeInfo byId = (NodeAction.NodeInfo) data(action.queryInfo(request, response,
                    "other-id", null, false));
            Assertions.assertEquals(admin ? List.of(other) : List.of(), byId.getRows());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"alice", "Query", "root", "admin"})
    void returnsSqlOnlyForAuthorizedQuery(String user) {
        setUser(user);
        ProfileManager manager = Mockito.mock(ProfileManager.class);
        Mockito.when(manager.getAllQueries()).thenReturn(List.of(
                profileRow(SummaryProfile.SUMMARY_KEYS, "other-id", "bob"),
                profileRow(SummaryProfile.SUMMARY_KEYS, "own-id", user)));
        try (MockedStatic<ProfileManager> managers = Mockito.mockStatic(ProfileManager.class)) {
            managers.when(ProfileManager::getInstance).thenReturn(manager);
            Assertions.assertEquals(Map.of("sql", "select 'own-id'"),
                    data(action.queryInfo(request, response, "own-id", false)));
            boolean admin = user.equals("root") || user.equals("admin");
            Assertions.assertEquals(admin ? Map.of("sql", "select 'other-id'") : Map.of(),
                    data(action.queryInfo(request, response, "other-id", false)));
            Assertions.assertEquals(Map.of(), data(action.queryInfo(request, response, "missing-id", false)));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void handlesEmptyProfilesAndMissingOwner(boolean missingOwner) {
        setUser("alice");
        ProfileManager manager = Mockito.mock(ProfileManager.class);
        Mockito.when(manager.getAllQueries()).thenReturn(missingOwner
                ? List.of(profileRow(SummaryProfile.SUMMARY_KEYS, "query-id", null)) : List.of());
        Mockito.when(manager.getQueryInfoByColumnNameList(QueryProfileAction.PROFILE_TITLE_NAMES))
                .thenReturn(missingOwner
                        ? List.of(profileRow(QueryProfileAction.PROFILE_TITLE_NAMES, "query-id", null)) : List.of());
        try (MockedStatic<ProfileManager> managers = Mockito.mockStatic(ProfileManager.class)) {
            managers.when(ProfileManager::getInstance).thenReturn(manager);
            Assertions.assertEquals(Map.of(), data(action.queryInfo(request, response, "query-id", false)));
            NodeAction.NodeInfo result = (NodeAction.NodeInfo) data(action.queryInfo(request, response,
                    null, null, false));
            Assertions.assertTrue(result.getRows().isEmpty());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void forwardsCredentialsAndAggregatesLocalResults(boolean sqlEndpoint) throws Exception {
        setUser("Query");
        ObjectMapper objectMapper = new ObjectMapper();
        String authorization = "Basic synthetic-test-credential";
        Mockito.when(request.getHeader(NodeAction.AUTHORIZATION)).thenReturn(authorization);
        ProfileManager manager = Mockito.mock(ProfileManager.class);
        Mockito.when(manager.getAllQueries()).thenReturn(List.of(
                profileRow(SummaryProfile.SUMMARY_KEYS, "other-id", "bob"),
                profileRow(SummaryProfile.SUMMARY_KEYS, "own-id", "Query")));
        Mockito.when(manager.getQueryInfoByColumnNameList(QueryProfileAction.PROFILE_TITLE_NAMES))
                .thenAnswer(invocation -> List.of(
                        profileRow(QueryProfileAction.PROFILE_TITLE_NAMES, "other-id", "bob"),
                        profileRow(QueryProfileAction.PROFILE_TITLE_NAMES, "own-id", "Query")));
        Env env = Mockito.mock(Env.class);
        Mockito.when(env.getSelfNode()).thenReturn(new HostInfo("127.0.0.1", 9010));
        try (MockedStatic<ProfileManager> managers = Mockito.mockStatic(ProfileManager.class);
                MockedStatic<Env> environments = Mockito.mockStatic(Env.class);
                MockedStatic<HttpUtils> http = Mockito.mockStatic(HttpUtils.class)) {
            managers.when(ProfileManager::getInstance).thenReturn(manager);
            environments.when(Env::getCurrentEnv).thenReturn(env);
            http.when(() -> HttpUtils.concatUrl(Mockito.any(), Mockito.anyString(), Mockito.anyMap()))
                    .thenCallRealMethod();
            http.when(() -> HttpUtils.parseResponse(Mockito.anyString())).thenCallRealMethod();
            http.when(HttpUtils::getFeList).thenReturn(List.of(
                    Pair.of("127.0.0.1", 8030), Pair.of("127.0.0.2", 8030)));
            MockedStatic.Verification getFromFe = () -> HttpUtils.doInternalGet(
                    Mockito.anyString(), Mockito.anyMap(), Mockito.eq(InternalHttpClientProvider.Target.FE));
            http.when(getFromFe).thenAnswer(invocation -> {
                String url = invocation.getArgument(0);
                Assertions.assertTrue(url.contains("is_all_node=false"));
                Assertions.assertEquals(Map.of(NodeAction.AUTHORIZATION, authorization), invocation.getArgument(1));
                // Simulate each FE's local handler, including its ownership filter.
                Object local = sqlEndpoint ? action.queryInfo(request, response, "own-id", false)
                        : action.queryInfo(request, response, null, null, false);
                // HTTP response bodies use Jackson. The persistence Gson excludes their unannotated fields.
                String json = objectMapper.writeValueAsString(((ResponseEntity<?>) local).getBody());
                Assertions.assertTrue(objectMapper.readTree(json).path("data").isObject());
                return json;
            });
            if (sqlEndpoint) {
                Assertions.assertEquals(Map.of("sql", "select 'own-id'"),
                        data(action.queryInfo(request, response, "own-id", true)));
            } else {
                NodeAction.NodeInfo result = (NodeAction.NodeInfo) data(action.queryInfo(request, response,
                        null, null, true));
                Assertions.assertEquals(2, result.getRows().size());
                for (List<String> row : result.getRows()) {
                    Assertions.assertEquals("own-id", row.get(0));
                    Assertions.assertEquals("Query", row.get(2));
                }
            }
            http.verify(getFromFe, Mockito.times(2));
        }
    }

    private static void setUser(String user) {
        ConnectContext context = new ConnectContext();
        context.setCurrentUserIdentity(UserIdentity.createAnalyzedUserIdentWithIp(user, "%"));
        context.setThreadLocalInfo();
    }

    private static Object data(Object result) {
        ResponseBody<?> body = (ResponseBody<?>) ((ResponseEntity<?>) result).getBody();
        Assertions.assertNotNull(body);
        Assertions.assertEquals(0, body.getCode());
        return body.getData();
    }

    private static List<String> profileRow(List<String> columns, String id, String user) {
        List<String> row = Lists.newArrayList(Collections.nCopies(columns.size(), "N/A"));
        row.set(columns.indexOf(SummaryProfile.PROFILE_ID), id);
        row.set(columns.indexOf(SummaryProfile.USER), user);
        row.set(columns.indexOf(SummaryProfile.TASK_TYPE), "Query");
        row.set(columns.indexOf(SummaryProfile.SQL_STATEMENT), "select '" + id + "'");
        row.set(columns.indexOf(SummaryProfile.END_TIME), "2026-12-02 12:00:00");
        if (columns.contains(QueryProfileAction.NODE)) {
            row.set(columns.indexOf(QueryProfileAction.NODE), null);
        }
        return row;
    }

    @Test
    void normalizesCurrentQueryRowsFromOldAndNewFrontends() {
        List<String> currentTitles = Lists.newArrayList(CurrentQueryStatisticsProcDir.TITLE_NAMES);
        currentTitles.add(0, "Frontend");
        List<String> currentRow = Lists.newArrayList(currentTitles);
        NodeAction.NodeInfo current = new NodeAction.NodeInfo(currentTitles, List.of(currentRow));
        Assertions.assertEquals(List.of(currentRow), QueryProfileAction.normalizeCurrentQueryRows(current));

        List<String> oldTitles = Lists.newArrayList(currentTitles);
        oldTitles.remove("SpillWriteBytesToRemoteStorage");
        oldTitles.remove("SpillReadBytesFromRemoteStorage");
        List<String> oldRow = Lists.newArrayList(oldTitles);
        NodeAction.NodeInfo old = new NodeAction.NodeInfo(oldTitles, List.of(oldRow));
        List<String> normalizedOld = QueryProfileAction.normalizeCurrentQueryRows(old).get(0);
        Assertions.assertEquals(currentTitles.size(), normalizedOld.size());
        for (String title : currentTitles) {
            String expected = oldTitles.contains(title) ? title : QueryStatisticsFormatter.getScanBytes(0);
            Assertions.assertEquals(expected, normalizedOld.get(currentTitles.indexOf(title)), title);
        }

        List<String> reversedTitles = Lists.newArrayList(currentTitles);
        Collections.reverse(reversedTitles);
        NodeAction.NodeInfo reversed = new NodeAction.NodeInfo(reversedTitles, List.of(reversedTitles));
        Assertions.assertEquals(currentRow, QueryProfileAction.normalizeCurrentQueryRows(reversed).get(0));
    }

    @Test
    void rejectsMalformedCurrentQueryRows() {
        List<String> titles = Lists.newArrayList(CurrentQueryStatisticsProcDir.TITLE_NAMES);
        titles.add(0, "Frontend");
        NodeAction.NodeInfo malformed = new NodeAction.NodeInfo(titles, List.of(List.of("too short")));
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> QueryProfileAction.normalizeCurrentQueryRows(malformed));
    }
}
