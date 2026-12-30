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

package org.apache.doris.authentication;

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.authentication.handler.AuthenticationPluginManager;
import org.apache.doris.authentication.spi.AuthenticationPlugin;
import org.apache.doris.authentication.spi.AuthenticationPluginFactory;
import org.apache.doris.catalog.Env;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.metric.MetricRepo;
import org.apache.doris.mysql.privilege.AccessControllerManager;
import org.apache.doris.mysql.privilege.Auth;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.mysql.privilege.User;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.trees.plans.commands.Command;
import org.apache.doris.persist.EditLog;
import org.apache.doris.qe.ConnectContext;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.Locale;

/**
 * An authentication integration named "bound", and one named "required" that only takes users bound to an external
 * identity, in an environment without a running frontend. The plugin behind them accepts any user and takes the
 * password for the name of the external principal.
 */
public abstract class AuthenticationBindingTestBase {
    protected Env env;
    protected Auth auth;
    protected EditLog editLog;
    protected AuthenticationIntegrationMgr integrations;
    protected ConnectContext context;
    private MockedStatic<Env> envStatic;
    private MockedStatic<MetricRepo> metrics;

    @BeforeEach
    protected void setUp() throws Exception {
        env = Mockito.mock(Env.class);
        envStatic = Mockito.mockStatic(Env.class);
        envStatic.when(Env::getCurrentEnv).thenReturn(env);
        metrics = Mockito.mockStatic(MetricRepo.class);
        editLog = Mockito.mock(EditLog.class);
        Mockito.when(env.getEditLog()).thenReturn(editLog);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        Mockito.when(catalog.getName()).thenReturn(InternalCatalog.INTERNAL_CATALOG_NAME);
        Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
        AccessControllerManager access = Mockito.mock(AccessControllerManager.class);
        Mockito.when(env.getAccessManager()).thenReturn(access);
        Mockito.when(access.checkGlobalPriv(Mockito.any(ConnectContext.class), Mockito.eq(PrivPredicate.GRANT)))
                .thenReturn(true);
        Mockito.when(access.checkGlobalPriv(Mockito.any(UserIdentity.class), Mockito.eq(PrivPredicate.GRANT)))
                .thenReturn(true);
        auth = new Auth();
        Mockito.when(env.getAuth()).thenReturn(auth);
        Mockito.when(access.getAuth()).thenReturn(auth);
        integrations = new AuthenticationIntegrationMgr();
        Mockito.when(env.getAuthenticationIntegrationMgr()).thenReturn(integrations);
        Mockito.when(env.getRoleMappingMgr()).thenReturn(new RoleMappingMgr());
        AuthenticationPluginManager plugins = new AuthenticationPluginManager();
        plugins.registerFactory(new BindingFactory());
        AuthenticationIntegrationRuntime runtime = new AuthenticationIntegrationRuntime(plugins);
        Mockito.when(env.getAuthenticationIntegrationRuntime()).thenReturn(runtime);
        integrations.createAuthenticationIntegration("bound", false,
                Collections.singletonMap("type", "binding_test"), "", "root");
        integrations.createAuthenticationIntegration("required", false,
                Collections.singletonMap("type", "binding_test"), "", "root");
        context = new ConnectContext();
        context.setEnv(env);
        context.setCurrentUserIdentity(UserIdentity.ROOT);
        context.setThreadLocalInfo();
    }

    @AfterEach
    protected void tearDown() {
        ConnectContext.remove();
        envStatic.close();
        metrics.close();
    }

    protected void execute(String sql) throws Exception {
        context.getState().reset();
        Command command = (Command) new NereidsParser().parseSingle(sql);
        command.run(context, null);
    }

    protected User user(String name) {
        return auth.getUserManager().getUserByUserIdentity(UserIdentity.createAnalyzedUserIdentWithIp(name, "%"));
    }

    private static class BindingFactory implements AuthenticationPluginFactory {
        @Override
        public String name() {
            return "binding_test";
        }

        @Override
        public AuthenticationPlugin create() {
            return new AuthenticationPlugin() {
                private boolean required;

                @Override
                public String name() {
                    return "binding_test";
                }

                @Override
                public void initialize(AuthenticationIntegration integration) {
                    required = "required".equals(integration.getName());
                }

                @Override
                public boolean supports(AuthenticationRequest request) {
                    return CredentialType.CLEAR_TEXT_PASSWORD.equals(request.getCredentialType());
                }

                @Override
                public boolean requiresClearPassword() {
                    return true;
                }

                @Override
                public boolean requiresBoundIdentity() {
                    return required;
                }

                @Override
                public String normalizeBoundIdentity(String identity) {
                    return identity == null ? null : identity.trim().toLowerCase(Locale.ROOT);
                }

                @Override
                public AuthenticationResult authenticate(AuthenticationRequest request,
                        AuthenticationIntegration integration) {
                    return AuthenticationResult.success(BasicPrincipal.builder().name(request.getUsername())
                            .authenticator(name()).externalPrincipal(
                                    new String(request.getCredential(), StandardCharsets.UTF_8)).build());
                }
            };
        }
    }
}
