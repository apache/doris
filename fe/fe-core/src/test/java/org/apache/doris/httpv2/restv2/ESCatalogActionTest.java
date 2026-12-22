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

package org.apache.doris.httpv2.restv2;

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Env;
import org.apache.doris.common.Config;
import org.apache.doris.connector.es.EsConnectorRestClient;
import org.apache.doris.connector.spi.Connector;
import org.apache.doris.datasource.CatalogMgr;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.datasource.plugin.PluginDrivenExternalCatalog;
import org.apache.doris.httpv2.entity.ResponseBody;
import org.apache.doris.httpv2.exception.BadRequestException;
import org.apache.doris.httpv2.exception.UnauthorizedException;
import org.apache.doris.mysql.privilege.AccessControllerManager;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.qe.ConnectContext;

import com.sun.net.httpserver.HttpServer;
import jakarta.servlet.http.HttpServlet;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.eclipse.jetty.ee11.servlet.ServletContextHandler;
import org.eclipse.jetty.ee11.servlet.ServletHolder;
import org.eclipse.jetty.http.HttpTester;
import org.eclipse.jetty.server.LocalConnector;
import org.eclipse.jetty.server.Server;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.springframework.http.ResponseEntity;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.StringReader;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Stream;

class ESCatalogActionTest {
    private static final String QUERY = "{\"query\":{\"match_all\":{}}}";

    private final List<String> upstreamRequests = new CopyOnWriteArrayList<>();
    private final HttpServletRequest request = Mockito.mock(HttpServletRequest.class);
    private final HttpServletResponse response = Mockito.mock(HttpServletResponse.class);
    private final PluginDrivenExternalCatalog catalog = Mockito.mock(PluginDrivenExternalCatalog.class);
    private final AccessControllerManager accessManager = Mockito.mock(AccessControllerManager.class);
    private final ESCatalogAction action = new PasswordCheckingAction();
    private MockedStatic<Env> environments;
    private HttpServer server;

    @BeforeEach
    void setUp() throws Exception {
        Env env = Mockito.mock(Env.class);
        InternalCatalog internal = Mockito.mock(InternalCatalog.class);
        CatalogMgr catalogMgr = Mockito.mock(CatalogMgr.class);
        Connector connector = Mockito.mock(Connector.class);
        Mockito.when(env.getInternalCatalog()).thenReturn(internal);
        Mockito.when(internal.getName()).thenReturn("internal");
        Mockito.when(env.getCatalogMgr()).thenReturn(catalogMgr);
        Mockito.when(env.getAccessManager()).thenReturn(accessManager);
        Mockito.when(catalogMgr.getCatalog("es_prod")).thenReturn(catalog);
        Mockito.when(catalog.getType()).thenReturn("es");
        Mockito.when(catalog.getConnector()).thenReturn(connector);
        Mockito.when(accessManager.checkGlobalPriv(Mockito.any(ConnectContext.class),
                Mockito.eq(PrivPredicate.ADMIN))).thenReturn(true);

        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            upstreamRequests.add(exchange.getRequestMethod() + " " + exchange.getRequestURI()
                    + " " + exchange.getRequestHeaders().getFirst("Authorization")
                    + " " + new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            byte[] result = "{}".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, result.length);
            exchange.getResponseBody().write(result);
            exchange.close();
        });
        server.start();
        EsConnectorRestClient client = new EsConnectorRestClient(
                new String[]{"http://127.0.0.1:" + server.getAddress().getPort()},
                "elastic", "catalog-secret", false);
        Mockito.when(connector.getRestPassthrough()).thenReturn(client::executePassthrough);

        environments = Mockito.mockStatic(Env.class);
        environments.when(Env::getCurrentEnv).thenReturn(env);
        Mockito.when(request.getScheme()).thenReturn("http");
        Mockito.when(request.getRemoteAddr()).thenReturn("127.0.0.1");
        Mockito.when(request.getParameter("catalog")).thenReturn("es_prod");
        Mockito.when(request.getParameter("table")).thenReturn("orders");
        authenticate("alice", "secret");
    }

    @AfterEach
    void tearDown() {
        if (environments != null) {
            environments.close();
        }
        if (server != null) {
            server.stop(0);
        }
        ConnectContext.remove();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void stillRequiresAuthenticationWithLegacyAuthDisabled(boolean search) throws Exception {
        boolean previous = Config.enable_all_http_auth;
        try {
            // Exercise the legacy switch in this controller unit test, without starting a FE.
            Config.enable_all_http_auth = false;
            Mockito.when(request.getHeader("Authorization")).thenReturn(null);
            Assertions.assertThrows(UnauthorizedException.class, () -> invoke(search));
            Mockito.verify(request, Mockito.never()).getReader();
            Mockito.verify(catalog, Mockito.never()).makeSureInitialized();
            Assertions.assertTrue(upstreamRequests.isEmpty());
        } finally {
            Config.enable_all_http_auth = previous;
        }
    }

    @ParameterizedTest
    @CsvSource({"false, false", "false, true", "true, false", "true, true"})
    void rejectsNonAdminEvenWithTableSelectAndStaleAdminContext(boolean search, boolean enableHttpAuth)
            throws Exception {
        boolean previousHttpAuth = Config.enable_all_http_auth;
        try {
            Config.enable_all_http_auth = enableHttpAuth;
            ConnectContext previous = new ConnectContext();
            previous.setCurrentUserIdentity(UserIdentity.ROOT);
            previous.setThreadLocalInfo();
            Mockito.when(accessManager.checkGlobalPriv(Mockito.any(ConnectContext.class),
                    Mockito.eq(PrivPredicate.ADMIN))).thenReturn(false);
            Mockito.when(accessManager.checkTblPriv(Mockito.any(UserIdentity.class), Mockito.eq("es_prod"),
                    Mockito.eq("default_db"), Mockito.eq("orders"), Mockito.eq(PrivPredicate.SELECT))).thenReturn(true);

            UnauthorizedException denied = Assertions.assertThrows(UnauthorizedException.class, () -> invoke(search));
            Assertions.assertEquals("Access denied; you need (at least one of) the Admin_priv"
                    + " privilege(s) for this operation", denied.getMessage());
            Mockito.verify(accessManager).checkGlobalPriv(Mockito.argThat((ConnectContext ctx) ->
                    "alice".equals(ctx.getCurrentUserIdentity().getQualifiedUser())
                            && "127.0.0.1".equals(ctx.getRemoteIP())), Mockito.eq(PrivPredicate.ADMIN));
            Mockito.verify(request, Mockito.never()).getReader();
            Mockito.verify(catalog, Mockito.never()).makeSureInitialized();
            Mockito.verify(catalog, Mockito.never()).getConnector();
            Assertions.assertTrue(upstreamRequests.isEmpty());
        } finally {
            Config.enable_all_http_auth = previousHttpAuth;
        }
    }

    @ParameterizedTest
    @NullAndEmptySource
    void rejectsMissingCatalogBeforeInitializingCatalog(String catalogName) throws Exception {
        Mockito.when(request.getParameter("catalog")).thenReturn(catalogName);
        for (boolean search : List.of(false, true)) {
            Assertions.assertThrows(BadRequestException.class, () -> invoke(search));
        }
        Mockito.verify(catalog, Mockito.never()).makeSureInitialized();
        Assertions.assertTrue(upstreamRequests.isEmpty());
    }

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = {"wrong-password"})
    void rejectsInvalidCredentialsBeforeReadingBody(String password) throws Exception {
        if (password == null) {
            Mockito.when(request.getHeader("Authorization")).thenReturn(null);
        } else {
            authenticate("alice", password);
        }
        for (boolean search : List.of(false, true)) {
            Assertions.assertThrows(UnauthorizedException.class, () -> invoke(search));
        }
        Mockito.verify(request, Mockito.never()).getReader();
        Mockito.verify(catalog, Mockito.never()).makeSureInitialized();
        Assertions.assertTrue(upstreamRequests.isEmpty());
    }

    @ParameterizedTest
    @MethodSource("invalidIndices")
    void rejectsInvalidIndexBeforeInitializingCatalog(boolean search, String table) throws Exception {
        Mockito.when(request.getParameter("table")).thenReturn(table);
        Assertions.assertThrows(BadRequestException.class, () -> invoke(search),
                "table must stay a single literal index: " + table);
        Mockito.verify(catalog, Mockito.never()).makeSureInitialized();
        Mockito.verify(catalog, Mockito.never()).getConnector();
        Assertions.assertTrue(upstreamRequests.isEmpty());
    }

    private static Stream<Arguments> invalidIndices() {
        return Stream.of(null, "", "orders/_delete_by_query?conflicts=proceed#", "../_search", ".", "..",
                "orders?x=1", "orders#", "orders\\_search", "orders/", "*", "orders*", "orders,private",
                "_all", "_orders_archive", "+orders_archive", "-orders_archive", "remote:orders", "orders:archive",
                "orders private", "orders\n", "orders\u0000")
                .flatMap(table -> Stream.of(false, true).map(search -> Arguments.of(search, table)));
    }

    @ParameterizedTest
    @CsvSource({
            "orders, orders",
            "orders-2026.12, orders-2026.12",
            ".hidden, .hidden",
            "orders_alias, orders_alias",
            "订单, %E8%AE%A2%E5%8D%95",
            "orders\u2003archive, orders%E2%80%83archive",
            "orders+archive, orders%2Barchive",
            "orders%archive, orders%25archive",
            "%2e%2e, %252e%252e",
            "orders%2f_delete_by_query%23, orders%252f_delete_by_query%2523",
            "orders%252f_delete_by_query%2523, orders%25252f_delete_by_query%252523"
    })
    void forwardsOnlyTheSelectedIndexAndOperation(String table, String encodedIndex) throws Exception {
        Mockito.when(request.getParameter("table")).thenReturn(table);
        assertSuccess(invoke(false));
        assertSuccess(invoke(true));
        String credentials = "Basic " + Base64.getEncoder()
                .encodeToString("elastic:catalog-secret".getBytes(StandardCharsets.UTF_8));
        Assertions.assertEquals(List.of("GET /" + encodedIndex + "/_mapping " + credentials + " ",
                "POST /" + encodedIndex + "/_search " + credentials + " " + QUERY), upstreamRequests);
    }

    @ParameterizedTest
    @ValueSource(strings = {"application/json", "application/x-www-form-urlencoded"})
    void preservesSearchFilterBeforeServletParameterParsing(String contentType) throws Exception {
        Env env = Env.getCurrentEnv();
        Server servletServer = new Server();
        LocalConnector connector = new LocalConnector(servletServer);
        servletServer.addConnector(connector);
        ServletContextHandler handler = new ServletContextHandler();
        handler.setContextPath("/");
        handler.addServlet(new ServletHolder(new HttpServlet() {
            @Override
            protected void doPost(HttpServletRequest servletRequest, HttpServletResponse servletResponse)
                    throws IOException {
                // Static mocks and the request context belong to the servlet worker thread.
                try (MockedStatic<Env> workerEnvironments = Mockito.mockStatic(Env.class)) {
                    workerEnvironments.when(Env::getCurrentEnv).thenReturn(env);
                    assertSuccess(action.search(servletRequest, servletResponse));
                } finally {
                    ConnectContext.remove();
                }
            }
        }), "/search");
        servletServer.setHandler(handler);
        String filter = "{\"query\":{\"term\":{\"id\":123}}}";
        String authorization = request.getHeader("Authorization");
        try {
            servletServer.start();
            String rawRequest = "POST /search?catalog=es_prod&table=orders HTTP/1.1\r\n"
                    + "Host: localhost\r\nAuthorization: " + authorization + "\r\n"
                    + "Content-Type: " + contentType + "\r\n"
                    + "Content-Length: " + filter.getBytes(StandardCharsets.UTF_8).length + "\r\n"
                    + "Connection: close\r\n\r\n" + filter;
            Assertions.assertEquals(200, HttpTester.parseResponse(connector.getResponse(rawRequest)).getStatus());
            String credentials = "Basic " + Base64.getEncoder()
                    .encodeToString("elastic:catalog-secret".getBytes(StandardCharsets.UTF_8));
            Assertions.assertEquals(List.of("POST /orders/_search " + credentials + " " + filter),
                    upstreamRequests);
        } finally {
            servletServer.stop();
        }
    }

    private Object invoke(boolean search) throws Exception {
        Mockito.when(request.getReader()).thenReturn(new BufferedReader(new StringReader(QUERY)));
        return search ? action.search(request, response) : action.getMapping(request, response);
    }

    private void authenticate(String user, String password) {
        Mockito.when(request.getHeader("Authorization")).thenReturn("Basic "
                + Base64.getEncoder().encodeToString((user + ":" + password).getBytes(StandardCharsets.UTF_8)));
    }

    private void assertSuccess(Object result) {
        ResponseBody<?> body = (ResponseBody<?>) ((ResponseEntity<?>) result).getBody();
        Assertions.assertNotNull(body);
        Assertions.assertEquals(0, body.getCode());
    }

    // Exercise the real HTTP credential parser and request context, with a local password verifier.
    private static class PasswordCheckingAction extends ESCatalogAction {
        @Override
        protected UserIdentity checkPassword(ActionAuthorizationInfo authInfo, HttpServletRequest request) {
            if (!"secret".equals(authInfo.password)) {
                throw new UnauthorizedException("Invalid test password");
            }
            return UserIdentity.createAnalyzedUserIdentWithIp(authInfo.fullUserName, "%");
        }
    }
}
