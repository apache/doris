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

package org.apache.doris.mysql.authenticate;

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.authentication.AuthenticationFailureType;
import org.apache.doris.authentication.AuthenticationIntegrationMeta;
import org.apache.doris.authentication.AuthenticationIntegrationMgr;
import org.apache.doris.authentication.AuthenticationIntegrationRuntime;
import org.apache.doris.authentication.BasicPrincipal;
import org.apache.doris.authentication.CredentialType;
import org.apache.doris.authentication.handler.AuthenticationPluginManager;
import org.apache.doris.authentication.spi.AuthenticationPlugin;
import org.apache.doris.catalog.Env;
import org.apache.doris.common.AuthenticationException;
import org.apache.doris.common.Config;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.datasource.DelegatedCredential;
import org.apache.doris.datasource.SessionContext;
import org.apache.doris.mysql.MysqlAuthPacket;
import org.apache.doris.mysql.MysqlChannel;
import org.apache.doris.mysql.MysqlHandshakePacket;
import org.apache.doris.mysql.MysqlProto;
import org.apache.doris.mysql.MysqlSerializer;
import org.apache.doris.mysql.authenticate.integration.AuthenticationIntegrationAuthenticator;
import org.apache.doris.mysql.authenticate.ldap.LdapManager;
import org.apache.doris.mysql.authenticate.password.ClearPassword;
import org.apache.doris.mysql.authenticate.password.ClearPasswordResolver;
import org.apache.doris.mysql.authenticate.password.NativePassword;
import org.apache.doris.mysql.authenticate.password.NativePasswordResolver;
import org.apache.doris.mysql.authenticate.password.PasswordResolver;
import org.apache.doris.mysql.authenticate.plugin.AuthenticationPluginAuthenticator;
import org.apache.doris.mysql.privilege.Auth;
import org.apache.doris.mysql.privilege.AuthenticationProtocol;
import org.apache.doris.mysql.privilege.User;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.QueryState;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;

class AuthenticatorManagerTest {
    private static final String USER_NAME = "alice";
    private static final String REMOTE_IP = "127.0.0.1";
    private static final String OIDC_ID_TOKEN = "eyJhbGciOiJub25lIn0.eyJzdWIiOiJhbGljZSJ9.signature";

    private Env env;
    private Auth auth;
    private MockedStatic<Env> envMockedStatic;
    private String originalFallbackChain;

    @BeforeEach
    void setUp() throws Exception {
        resetAuthenticatorManagerState();
        originalFallbackChain = Config.authentication_chain;
        Config.authentication_chain = "";

        env = Mockito.mock(Env.class);
        auth = Mockito.mock(Auth.class);

        envMockedStatic = Mockito.mockStatic(Env.class);
        envMockedStatic.when(Env::getCurrentEnv).thenReturn(env);
        Mockito.when(env.getAuth()).thenReturn(auth);
    }

    @AfterEach
    void tearDown() throws Exception {
        Config.authentication_chain = originalFallbackChain;
        if (envMockedStatic != null) {
            envMockedStatic.close();
        }
        resetAuthenticatorManagerState();
    }

    @Test
    void testSingleStepAuthenticationHonorsBootstrapPolicy() throws Exception {
        AuthenticatorManager manager = Mockito.spy(new AuthenticatorManager("default"));
        Authenticator primary = Mockito.mock(Authenticator.class);
        Mockito.when(primary.acceptsSingleStepRequest()).thenReturn(true);
        Mockito.when(primary.authenticate(Mockito.any())).thenReturn(new AuthenticateResponse(true, UserIdentity.ROOT));
        Mockito.doReturn(primary).when(manager).chooseAuthenticator(USER_NAME, REMOTE_IP);
        Mockito.when(auth.isSecureInitialization()).thenReturn(true);
        Mockito.when(auth.checkBootstrapAuthentication(UserIdentity.ROOT, REMOTE_IP, AuthenticationProtocol.OTHER))
                .thenThrow(new AuthenticationException(ErrorCode.ERR_ACCESS_DENIED_ERROR, USER_NAME, "NO"));

        Assertions.assertFalse(manager.authenticate(clearCredential(), false).isSuccess());

        Mockito.when(auth.isSecureInitialization()).thenReturn(false);
        Assertions.assertTrue(manager.authenticate(clearCredential(), false).isSuccess());
    }

    @Test
    void testSingleStepOidcRequiresSecureTransportBeforeCallingAuthenticator() throws Exception {
        AuthenticatorManager manager = Mockito.spy(new AuthenticatorManager("default"));
        Authenticator primary = Mockito.mock(Authenticator.class);
        Mockito.when(primary.acceptsSingleStepRequest()).thenReturn(true);
        Mockito.doReturn(primary).when(manager).chooseAuthenticator(USER_NAME, REMOTE_IP);
        AuthenticateRequest request = AuthenticateRequest.builder()
                .userName(USER_NAME)
                .remoteHost(REMOTE_IP)
                .clientType("arrow-flight-sql")
                .credentialType(CredentialType.OIDC_ID_TOKEN)
                .credential(new byte[] {1})
                .build();

        AuthenticateResponse result = manager.authenticate(request, false);

        Assertions.assertFalse(result.isSuccess());
        Assertions.assertTrue(result.getFailureSummary().getClientVisibleMessage().contains("secure transport"));
        Mockito.verify(primary, Mockito.never()).authenticate(Mockito.any());
        Mockito.verify(manager, Mockito.never()).getAuthenticationChainAuthenticator();
    }

    @Test
    void testBoundIamRequiresTlsByIntegrationType() throws Exception {
        AuthenticationPlugin plugin = installIamIntegration();
        User binding = Mockito.mock(User.class);
        Mockito.when(binding.getAuthIntegration()).thenReturn("company_login");
        Mockito.when(auth.getAuthenticationBinding(USER_NAME, REMOTE_IP)).thenReturn(binding);

        AuthenticateResponse result = new AuthenticatorManager("default").authenticate(clearCredential(), false);

        Assertions.assertFalse(result.isSuccess());
        Assertions.assertTrue(result.getFailureSummary().getClientVisibleMessage().contains("secure transport"));
        Mockito.verify(plugin, Mockito.never()).authenticate(Mockito.any(), Mockito.any());
    }

    @Test
    void testUnboundIamChainRequiresTlsForPasswordTypedCredential() throws Exception {
        AuthenticationPlugin plugin = installIamIntegration();
        Config.authentication_chain = "company_login";
        AuthenticatorManager manager = Mockito.spy(new AuthenticatorManager("default"));
        Authenticator primary = Mockito.mock(Authenticator.class);
        Mockito.when(primary.acceptsSingleStepRequest()).thenReturn(true);
        Mockito.when(primary.authenticate(Mockito.any())).thenReturn(AuthenticateResponse.failedResponse);
        Mockito.doReturn(primary).when(manager).chooseAuthenticator(USER_NAME, REMOTE_IP);

        AuthenticateResponse result = manager.authenticate(clearCredential(), false);

        Assertions.assertFalse(result.isSuccess());
        Assertions.assertTrue(result.getFailureSummary().getClientVisibleMessage().contains("secure transport"));
        Mockito.verify(plugin).supports(Mockito.argThat(request ->
                CredentialType.CLEAR_TEXT_PASSWORD.equals(request.getCredentialType())));
        Mockito.verify(plugin, Mockito.never()).authenticate(Mockito.any(), Mockito.any());
    }

    @Test
    void testOrdinaryMysqlPasswordIsNotClassifiedByJwtShape() throws Exception {
        AuthenticatorManager manager = Mockito.spy(new AuthenticatorManager("default"));
        Authenticator primary = Mockito.mock(Authenticator.class);
        PasswordResolver resolver = Mockito.mock(PasswordResolver.class);
        Mockito.when(primary.getPasswordResolver()).thenReturn(resolver);
        Mockito.doReturn(primary).when(manager).chooseAuthenticator(USER_NAME, REMOTE_IP);
        Mockito.when(resolver.resolveAuthenticateRequest(Mockito.eq(USER_NAME), Mockito.any(), Mockito.any(),
                Mockito.any(), Mockito.any(), Mockito.any())).thenReturn(authenticateRequest(
                        new ClearPassword("eyJsynthetic.password.shape")));
        Mockito.when(primary.authenticate(Mockito.any())).thenReturn(new AuthenticateResponse(true,
                UserIdentity.createAnalyzedUserIdentWithIp(USER_NAME, REMOTE_IP), false));
        ConnectContext context = mockContext(new QueryState());

        Assertions.assertTrue(manager.authenticate(context, USER_NAME, context.getMysqlChannel(),
                Mockito.mock(MysqlSerializer.class), Mockito.mock(MysqlAuthPacket.class),
                Mockito.mock(MysqlHandshakePacket.class)));
        Mockito.verify(primary).authenticate(Mockito.any());
    }

    private AuthenticationPlugin installIamIntegration() throws Exception {
        AuthenticationIntegrationMeta meta = new AuthenticationIntegrationMeta("company_login", "aws_iam",
                Map.of(), "", USER_NAME, 1, USER_NAME, 1);
        AuthenticationIntegrationMgr integrations = Mockito.mock(AuthenticationIntegrationMgr.class);
        Mockito.when(integrations.getAuthenticationIntegration("company_login")).thenReturn(meta);
        Mockito.when(env.getAuthenticationIntegrationMgr()).thenReturn(integrations);
        AuthenticationPluginManager plugins = Mockito.mock(AuthenticationPluginManager.class);
        AuthenticationPlugin plugin = Mockito.mock(AuthenticationPlugin.class);
        Mockito.when(plugins.hasFactory("aws_iam")).thenReturn(true);
        Mockito.when(plugins.createPlugin(Mockito.any())).thenReturn(plugin);
        Mockito.when(plugin.supports(Mockito.any())).thenReturn(true);
        Mockito.when(env.getAuthenticationIntegrationRuntime()).thenReturn(new AuthenticationIntegrationRuntime(plugins));
        return plugin;
    }

    private static AuthenticateRequest clearCredential() {
        return AuthenticateRequest.builder().userName(USER_NAME).remoteHost(REMOTE_IP).clientType("arrow-flight-sql")
                .credentialType(CredentialType.CLEAR_TEXT_PASSWORD)
                .credential(new byte[] {1}).build();
    }

    @Test
    void testSingleStepDoesNotInvokeHandshakeOnlyAuthenticator() throws Exception {
        AuthenticatorManager manager = Mockito.spy(new AuthenticatorManager("default"));
        Authenticator legacy = Mockito.mock(Authenticator.class);
        Mockito.doReturn(legacy).when(manager).chooseAuthenticator(USER_NAME, REMOTE_IP);

        AuthenticateRequest request = authenticateRequest(new ClearPassword("secret")).orElseThrow();
        AuthenticateResponse result = manager.authenticate(request, false);

        Assertions.assertFalse(result.isSuccess());
        Assertions.assertTrue(result.getFailureSummary().getClientVisibleMessage().contains("unavailable"));
        Mockito.verify(legacy, Mockito.never()).authenticate(Mockito.any());
        Mockito.verify(legacy, Mockito.never()).getPasswordResolver();
    }

    @Test
    void testBoundClearCredentialsRequireRealTlsBeforeResolver() throws Exception {
        AuthenticationIntegrationAuthenticator bound = Mockito.mock(AuthenticationIntegrationAuthenticator.class);
        Mockito.when(bound.isBoundAuthentication()).thenReturn(true);
        Mockito.when(bound.prepareBoundAuthentication()).thenReturn(true);
        AuthenticatorManager manager = Mockito.spy(new AuthenticatorManager(AuthenticateType.DEFAULT.name()));
        Mockito.doReturn(bound).when(manager).chooseAuthenticator(USER_NAME, REMOTE_IP);
        QueryState state = new QueryState();
        ConnectContext context = mockContext(state);
        Assertions.assertFalse(manager.authenticate(context, USER_NAME, context.getMysqlChannel(),
                Mockito.mock(MysqlSerializer.class), Mockito.mock(MysqlAuthPacket.class),
                Mockito.mock(MysqlHandshakePacket.class)));
        Assertions.assertEquals(ErrorCode.ERR_SECURE_TRANSPORT_REQUIRED, state.getErrorCode());
        Mockito.verify(bound, Mockito.never()).getPasswordResolver();
        Mockito.verify(bound, Mockito.never()).authenticate(Mockito.any());
    }

    @Test
    void testBoundAuthenticationFailureNeverUsesChain() throws Exception {
        Config.authentication_chain = "corp_ldap";
        AuthenticationIntegrationAuthenticator bound = Mockito.mock(AuthenticationIntegrationAuthenticator.class);
        Mockito.when(bound.isBoundAuthentication()).thenReturn(true);
        Mockito.when(bound.prepareBoundAuthentication()).thenReturn(false);
        PasswordResolver resolver = Mockito.mock(PasswordResolver.class);
        Mockito.when(bound.getPasswordResolver()).thenReturn(resolver);
        Mockito.when(resolver.resolveAuthenticateRequest(Mockito.eq(USER_NAME), Mockito.any(), Mockito.any(),
                Mockito.any(), Mockito.any(), Mockito.any()))
                .thenReturn(authenticateRequest(new ClearPassword("secret")));
        Mockito.when(bound.authenticate(Mockito.any())).thenReturn(AuthenticateResponse.failedResponse);
        AuthenticatorManager manager = Mockito.spy(new AuthenticatorManager(AuthenticateType.DEFAULT.name()));
        Mockito.doReturn(bound).when(manager).chooseAuthenticator(USER_NAME, REMOTE_IP);
        QueryState state = new QueryState();
        ConnectContext context = mockContext(state);
        Assertions.assertFalse(manager.authenticate(context, USER_NAME, context.getMysqlChannel(),
                Mockito.mock(MysqlSerializer.class), Mockito.mock(MysqlAuthPacket.class),
                Mockito.mock(MysqlHandshakePacket.class)));
        Mockito.verify(manager, Mockito.never()).getAuthenticationChainAuthenticator();
    }

    @Test
    void testChooseAuthenticatorUsesConfiguredPluginForExistingLocalUser() {
        Mockito.when(auth.doesUserExist(USER_NAME, REMOTE_IP)).thenReturn(true);

        AuthenticatorManager manager = new AuthenticatorManager("test_plugin");

        Authenticator authenticator = manager.chooseAuthenticator(USER_NAME, REMOTE_IP);
        Assertions.assertTrue(authenticator instanceof AuthenticationPluginAuthenticator);
    }

    @Test
    void testChooseAuthenticatorUsesPluginFactoryWhenLegacyAuthenticatorMissing() {
        AuthenticatorManager manager = new AuthenticatorManager("test_plugin");

        Authenticator authenticator = manager.chooseAuthenticator(USER_NAME, REMOTE_IP);
        Assertions.assertTrue(authenticator instanceof AuthenticationPluginAuthenticator);
    }

    @Test
    void testPasswordAliasUsesDefaultAuthenticator() {
        AuthenticatorManager manager = new AuthenticatorManager("password");

        Authenticator authenticator = manager.chooseAuthenticator(USER_NAME, REMOTE_IP);
        Assertions.assertTrue(authenticator instanceof DefaultAuthenticator);
    }

    @Test
    void testChooseAuthenticatorReadsVolatileOnce() throws Exception {
        Authenticator first = Mockito.mock(Authenticator.class);
        Authenticator second = Mockito.mock(Authenticator.class);
        Mockito.when(first.canDeal(USER_NAME)).thenAnswer(invocation -> {
            setStaticField("authTypeAuthenticator", second);
            return true;
        });

        AuthenticatorManager manager = new AuthenticatorManager(AuthenticateType.DEFAULT.name());
        setStaticField("authTypeAuthenticator", first);
        setStaticField("defaultAuthenticator", Mockito.mock(Authenticator.class));

        Authenticator authenticator = manager.chooseAuthenticator(USER_NAME, REMOTE_IP);
        Assertions.assertSame(first, authenticator);
    }

    @Test
    void testAuthenticateFallsBackToAuthenticationChainWhenConfigured() throws Exception {
        Config.authentication_chain = "corp_ldap";

        Authenticator primaryAuthenticator = Mockito.mock(Authenticator.class);
        PasswordResolver primaryResolver = Mockito.mock(PasswordResolver.class);
        Mockito.when(primaryAuthenticator.canDeal(USER_NAME)).thenReturn(true);
        Mockito.when(primaryAuthenticator.getPasswordResolver()).thenReturn(primaryResolver);
        Mockito.when(primaryResolver.resolveAuthenticateRequest(Mockito.eq(USER_NAME), Mockito.any(), Mockito.any(),
                Mockito.any(), Mockito.any(), Mockito.any()))
                .thenReturn(authenticateRequest(new ClearPassword("secret")));
        Mockito.when(primaryAuthenticator.authenticate(Mockito.any()))
                .thenReturn(AuthenticateResponse.failedResponse);

        Authenticator chainAuthenticator = Mockito.mock(Authenticator.class);
        Mockito.when(chainAuthenticator.canDeal(USER_NAME)).thenReturn(true);
        Mockito.when(chainAuthenticator.authenticate(Mockito.any()))
                .thenReturn(new AuthenticateResponse(true,
                        org.apache.doris.analysis.UserIdentity.createAnalyzedUserIdentWithIp(USER_NAME, REMOTE_IP),
                        true));

        AuthenticatorManager manager = Mockito.spy(new AuthenticatorManager(AuthenticateType.DEFAULT.name()));
        setStaticField("authTypeAuthenticator", primaryAuthenticator);
        setStaticField("authTypeIdentifier", AuthenticateType.DEFAULT.name());
        Mockito.doReturn(chainAuthenticator).when(manager).getAuthenticationChainAuthenticator();

        QueryState state = new QueryState();
        ConnectContext context = mockContext(state);

        boolean result = manager.authenticate(context, USER_NAME, context.getMysqlChannel(),
                Mockito.mock(MysqlSerializer.class), Mockito.mock(MysqlAuthPacket.class),
                Mockito.mock(MysqlHandshakePacket.class));

        Assertions.assertTrue(result);
        Assertions.assertEquals(QueryState.MysqlStateType.OK, state.getStateType());
        Mockito.verify(primaryAuthenticator).authenticate(Mockito.any());
        Mockito.verify(chainAuthenticator).authenticate(Mockito.any());
        Mockito.verify(context).setIsTempUser(true);
    }

    @Test
    void testAuthenticateReportsOperationalFailureSummaryWhenAllAttemptsFail() throws Exception {
        Config.authentication_chain = "corp_oidc";

        Authenticator primaryAuthenticator = Mockito.mock(Authenticator.class);
        PasswordResolver primaryResolver = Mockito.mock(PasswordResolver.class);
        Mockito.when(primaryAuthenticator.canDeal(USER_NAME)).thenReturn(true);
        Mockito.when(primaryAuthenticator.getPasswordResolver()).thenReturn(primaryResolver);
        Mockito.when(primaryResolver.resolveAuthenticateRequest(Mockito.eq(USER_NAME), Mockito.any(), Mockito.any(),
                Mockito.any(), Mockito.any(), Mockito.any()))
                .thenReturn(authenticateRequest(new ClearPassword("secret")));
        Mockito.when(primaryAuthenticator.authenticate(Mockito.any()))
                .thenReturn(AuthenticateResponse.failed(AuthenticationFailureSummary.forFailureType(
                        AuthenticationFailureType.SOURCE_UNAVAILABLE,
                        "primary authentication backend timed out")));

        Authenticator chainAuthenticator = Mockito.mock(Authenticator.class);
        Mockito.when(chainAuthenticator.canDeal(USER_NAME)).thenReturn(true);
        Mockito.when(chainAuthenticator.authenticate(Mockito.any()))
                .thenReturn(AuthenticateResponse.failed(AuthenticationFailureSummary.forFailureType(
                        AuthenticationFailureType.MISCONFIGURED,
                        "OIDC integration local_oidc is misconfigured")));

        AuthenticatorManager manager = Mockito.spy(new AuthenticatorManager(AuthenticateType.DEFAULT.name()));
        setStaticField("authTypeAuthenticator", primaryAuthenticator);
        setStaticField("authTypeIdentifier", AuthenticateType.DEFAULT.name());
        Mockito.doReturn(chainAuthenticator).when(manager).getAuthenticationChainAuthenticator();

        QueryState state = new QueryState();
        ConnectContext context = mockContext(state);

        boolean result = manager.authenticate(context, USER_NAME, context.getMysqlChannel(),
                Mockito.mock(MysqlSerializer.class), Mockito.mock(MysqlAuthPacket.class),
                Mockito.mock(MysqlHandshakePacket.class));

        Assertions.assertFalse(result);
        Assertions.assertEquals(QueryState.MysqlStateType.ERR, state.getStateType());
        Assertions.assertEquals(ErrorCode.ERR_UNKNOWN_ERROR, state.getErrorCode());
        Assertions.assertEquals(
                "Authentication failed because no configured authentication method succeeded due to service "
                        + "or configuration issues; check FE logs for details",
                state.getErrorMessage());
    }

    @Test
    void testAuthenticateKeepsAccessDeniedWhenAnyAttemptHasSensitiveFailure() throws Exception {
        Config.authentication_chain = "corp_oidc";

        Authenticator primaryAuthenticator = Mockito.mock(Authenticator.class);
        PasswordResolver primaryResolver = Mockito.mock(PasswordResolver.class);
        Mockito.when(primaryAuthenticator.canDeal(USER_NAME)).thenReturn(true);
        Mockito.when(primaryAuthenticator.getPasswordResolver()).thenReturn(primaryResolver);
        Mockito.when(primaryResolver.resolveAuthenticateRequest(Mockito.eq(USER_NAME), Mockito.any(), Mockito.any(),
                Mockito.any(), Mockito.any(), Mockito.any()))
                .thenReturn(authenticateRequest(new ClearPassword("secret")));
        Mockito.when(primaryAuthenticator.authenticate(Mockito.any()))
                .thenReturn(AuthenticateResponse.failed(AuthenticationFailureSummary.forFailureType(
                        AuthenticationFailureType.BAD_CREDENTIAL,
                        "password mismatch")));

        Authenticator chainAuthenticator = Mockito.mock(Authenticator.class);
        Mockito.when(chainAuthenticator.canDeal(USER_NAME)).thenReturn(true);
        Mockito.when(chainAuthenticator.authenticate(Mockito.any()))
                .thenReturn(AuthenticateResponse.failed(AuthenticationFailureSummary.forFailureType(
                        AuthenticationFailureType.MISCONFIGURED,
                        "OIDC integration local_oidc is misconfigured")));

        AuthenticatorManager manager = Mockito.spy(new AuthenticatorManager(AuthenticateType.DEFAULT.name()));
        setStaticField("authTypeAuthenticator", primaryAuthenticator);
        setStaticField("authTypeIdentifier", AuthenticateType.DEFAULT.name());
        Mockito.doReturn(chainAuthenticator).when(manager).getAuthenticationChainAuthenticator();

        QueryState state = new QueryState();
        ConnectContext context = mockContext(state);

        boolean result = manager.authenticate(context, USER_NAME, context.getMysqlChannel(),
                Mockito.mock(MysqlSerializer.class), Mockito.mock(MysqlAuthPacket.class),
                Mockito.mock(MysqlHandshakePacket.class));

        Assertions.assertFalse(result);
        Assertions.assertEquals(QueryState.MysqlStateType.ERR, state.getStateType());
        Assertions.assertEquals(ErrorCode.ERR_ACCESS_DENIED_ERROR, state.getErrorCode());
        Assertions.assertEquals(ErrorCode.ERR_ACCESS_DENIED_ERROR.formatErrorMsg(USER_NAME, REMOTE_IP, "YES"),
                state.getErrorMessage());
    }

    @Test
    void testAuthenticateExposesClientSafeOidcCredentialFailure() throws Exception {
        Config.authentication_chain = "";

        Authenticator primaryAuthenticator = Mockito.mock(Authenticator.class);
        PasswordResolver primaryResolver = Mockito.mock(PasswordResolver.class);
        Mockito.when(primaryAuthenticator.canDeal(USER_NAME)).thenReturn(true);
        Mockito.when(primaryAuthenticator.getPasswordResolver()).thenReturn(primaryResolver);
        Mockito.when(primaryResolver.resolveAuthenticateRequest(Mockito.eq(USER_NAME), Mockito.any(), Mockito.any(),
                Mockito.any(), Mockito.any(), Mockito.any()))
                .thenReturn(authenticateRequest(new ClearPassword("secret")));
        Mockito.when(primaryAuthenticator.authenticate(Mockito.any()))
                .thenReturn(AuthenticateResponse.failed(AuthenticationFailureSummary.forClientVisibleFailure(
                        AuthenticationFailureType.BAD_CREDENTIAL,
                        "OIDC token has expired",
                        "OIDC token has expired")));

        AuthenticatorManager manager = new AuthenticatorManager(AuthenticateType.DEFAULT.name());
        setStaticField("authTypeAuthenticator", primaryAuthenticator);
        setStaticField("authTypeIdentifier", AuthenticateType.DEFAULT.name());

        QueryState state = new QueryState();
        ConnectContext context = mockContext(state);

        boolean result = manager.authenticate(context, USER_NAME, context.getMysqlChannel(),
                Mockito.mock(MysqlSerializer.class), Mockito.mock(MysqlAuthPacket.class),
                Mockito.mock(MysqlHandshakePacket.class));

        Assertions.assertFalse(result);
        Assertions.assertEquals(QueryState.MysqlStateType.ERR, state.getStateType());
        Assertions.assertEquals(ErrorCode.ERR_UNKNOWN_ERROR, state.getErrorCode());
        Assertions.assertEquals("OIDC token has expired", state.getErrorMessage());
    }

    @Test
    void testAuthenticateKeepsAccessDeniedWhenSensitiveFailureCoexistsWithClientSafeFailure() throws Exception {
        Config.authentication_chain = "corp_oidc";

        Authenticator primaryAuthenticator = Mockito.mock(Authenticator.class);
        PasswordResolver primaryResolver = Mockito.mock(PasswordResolver.class);
        Mockito.when(primaryAuthenticator.canDeal(USER_NAME)).thenReturn(true);
        Mockito.when(primaryAuthenticator.getPasswordResolver()).thenReturn(primaryResolver);
        Mockito.when(primaryResolver.resolveAuthenticateRequest(Mockito.eq(USER_NAME), Mockito.any(), Mockito.any(),
                Mockito.any(), Mockito.any(), Mockito.any()))
                .thenReturn(authenticateRequest(new ClearPassword("secret")));
        Mockito.when(primaryAuthenticator.authenticate(Mockito.any()))
                .thenReturn(AuthenticateResponse.failed(AuthenticationFailureSummary.forFailureType(
                        AuthenticationFailureType.BAD_CREDENTIAL,
                        "password mismatch")));

        Authenticator chainAuthenticator = Mockito.mock(Authenticator.class);
        Mockito.when(chainAuthenticator.canDeal(USER_NAME)).thenReturn(true);
        Mockito.when(chainAuthenticator.authenticate(Mockito.any()))
                .thenReturn(AuthenticateResponse.failed(AuthenticationFailureSummary.forClientVisibleFailure(
                        AuthenticationFailureType.BAD_CREDENTIAL,
                        "OIDC token has expired",
                        "OIDC token has expired")));

        AuthenticatorManager manager = Mockito.spy(new AuthenticatorManager(AuthenticateType.DEFAULT.name()));
        setStaticField("authTypeAuthenticator", primaryAuthenticator);
        setStaticField("authTypeIdentifier", AuthenticateType.DEFAULT.name());
        Mockito.doReturn(chainAuthenticator).when(manager).getAuthenticationChainAuthenticator();

        QueryState state = new QueryState();
        ConnectContext context = mockContext(state);

        boolean result = manager.authenticate(context, USER_NAME, context.getMysqlChannel(),
                Mockito.mock(MysqlSerializer.class), Mockito.mock(MysqlAuthPacket.class),
                Mockito.mock(MysqlHandshakePacket.class));

        Assertions.assertFalse(result);
        Assertions.assertEquals(QueryState.MysqlStateType.ERR, state.getStateType());
        Assertions.assertEquals(ErrorCode.ERR_ACCESS_DENIED_ERROR, state.getErrorCode());
        Assertions.assertEquals(ErrorCode.ERR_ACCESS_DENIED_ERROR.formatErrorMsg(USER_NAME, REMOTE_IP, "YES"),
                state.getErrorMessage());
    }

    @Test
    void testAuthenticateOverridesLegacyAccessDeniedWithClientSafeOidcFailure() throws Exception {
        Config.authentication_chain = "corp_oidc";

        QueryState state = new QueryState();
        ConnectContext context = mockContext(state);

        Authenticator primaryAuthenticator = Mockito.mock(Authenticator.class);
        PasswordResolver primaryResolver = Mockito.mock(PasswordResolver.class);
        Mockito.when(primaryAuthenticator.canDeal(USER_NAME)).thenReturn(true);
        Mockito.when(primaryAuthenticator.getPasswordResolver()).thenReturn(primaryResolver);
        Mockito.when(primaryResolver.resolveAuthenticateRequest(Mockito.eq(USER_NAME), Mockito.any(), Mockito.any(),
                Mockito.any(), Mockito.any(), Mockito.any()))
                .thenReturn(authenticateRequest(new ClearPassword("secret")));
        Mockito.when(primaryAuthenticator.authenticate(Mockito.any())).thenAnswer(invocation -> {
            state.setError(ErrorCode.ERR_ACCESS_DENIED_ERROR,
                    ErrorCode.ERR_ACCESS_DENIED_ERROR.formatErrorMsg(USER_NAME, REMOTE_IP, "YES"));
            return AuthenticateResponse.failedResponse;
        });

        Authenticator chainAuthenticator = Mockito.mock(Authenticator.class);
        Mockito.when(chainAuthenticator.canDeal(USER_NAME)).thenReturn(true);
        Mockito.when(chainAuthenticator.authenticate(Mockito.any()))
                .thenReturn(AuthenticateResponse.failed(AuthenticationFailureSummary.forClientVisibleFailure(
                        AuthenticationFailureType.BAD_CREDENTIAL,
                        "OIDC token has expired",
                        "OIDC token has expired")));

        AuthenticatorManager manager = Mockito.spy(new AuthenticatorManager(AuthenticateType.DEFAULT.name()));
        setStaticField("authTypeAuthenticator", primaryAuthenticator);
        setStaticField("authTypeIdentifier", AuthenticateType.DEFAULT.name());
        Mockito.doReturn(chainAuthenticator).when(manager).getAuthenticationChainAuthenticator();

        boolean result = manager.authenticate(context, USER_NAME, context.getMysqlChannel(),
                Mockito.mock(MysqlSerializer.class), Mockito.mock(MysqlAuthPacket.class),
                Mockito.mock(MysqlHandshakePacket.class));

        Assertions.assertFalse(result);
        Assertions.assertEquals(QueryState.MysqlStateType.ERR, state.getStateType());
        Assertions.assertEquals(ErrorCode.ERR_UNKNOWN_ERROR, state.getErrorCode());
        Assertions.assertEquals("OIDC token has expired", state.getErrorMessage());
    }

    @Test
    void testAuthenticateFallsBackToAuthenticationChainForMissingLocalUser() throws Exception {
        Config.authentication_chain = "corp_ldap";
        Mockito.when(auth.doesUserExist(USER_NAME, REMOTE_IP)).thenReturn(false);

        Authenticator primaryAuthenticator = Mockito.mock(Authenticator.class);
        PasswordResolver primaryResolver = Mockito.mock(PasswordResolver.class);
        Mockito.when(primaryAuthenticator.canDeal(USER_NAME)).thenReturn(true);
        Mockito.when(primaryAuthenticator.getPasswordResolver()).thenReturn(primaryResolver);
        Mockito.when(primaryResolver.resolveAuthenticateRequest(Mockito.eq(USER_NAME), Mockito.any(), Mockito.any(),
                Mockito.any(), Mockito.any(), Mockito.any()))
                .thenReturn(authenticateRequest(new ClearPassword("secret")));
        Mockito.when(primaryAuthenticator.authenticate(Mockito.any()))
                .thenReturn(AuthenticateResponse.failedResponse);

        Authenticator chainAuthenticator = Mockito.mock(Authenticator.class);
        PasswordResolver chainResolver = Mockito.mock(PasswordResolver.class);
        Mockito.when(chainAuthenticator.canDeal(USER_NAME)).thenReturn(true);
        Mockito.when(chainAuthenticator.getPasswordResolver()).thenReturn(chainResolver);
        Mockito.when(chainResolver.resolveAuthenticateRequest(Mockito.eq(USER_NAME), Mockito.any(), Mockito.any(),
                Mockito.any(), Mockito.any(), Mockito.any()))
                .thenReturn(authenticateRequest(new ClearPassword("secret")));
        Mockito.when(chainAuthenticator.authenticate(Mockito.any()))
                .thenReturn(new AuthenticateResponse(true,
                        org.apache.doris.analysis.UserIdentity.createAnalyzedUserIdentWithIp(USER_NAME, REMOTE_IP),
                        true));

        AuthenticatorManager manager = Mockito.spy(new AuthenticatorManager(AuthenticateType.DEFAULT.name()));
        setStaticField("authTypeAuthenticator", primaryAuthenticator);
        setStaticField("authTypeIdentifier", AuthenticateType.DEFAULT.name());
        Mockito.doReturn(chainAuthenticator).when(manager).getAuthenticationChainAuthenticator();

        QueryState state = new QueryState();
        ConnectContext context = mockContext(state);

        boolean result = manager.authenticate(context, USER_NAME, context.getMysqlChannel(),
                Mockito.mock(MysqlSerializer.class), Mockito.mock(MysqlAuthPacket.class),
                Mockito.mock(MysqlHandshakePacket.class));

        Assertions.assertTrue(result);
        Mockito.verify(chainAuthenticator).authenticate(Mockito.any());
        Mockito.verify(context).setIsTempUser(true);
    }

    @Test
    void testAuthenticateStoresPrincipalAndGrantedRolesOnContext() throws Exception {
        Config.authentication_chain = "corp_ldap";

        Authenticator primaryAuthenticator = Mockito.mock(Authenticator.class);
        PasswordResolver primaryResolver = Mockito.mock(PasswordResolver.class);
        Mockito.when(primaryAuthenticator.canDeal(USER_NAME)).thenReturn(true);
        Mockito.when(primaryAuthenticator.getPasswordResolver()).thenReturn(primaryResolver);
        Mockito.when(primaryResolver.resolveAuthenticateRequest(Mockito.eq(USER_NAME), Mockito.any(), Mockito.any(),
                Mockito.any(), Mockito.any(), Mockito.any()))
                .thenReturn(authenticateRequest(new ClearPassword("secret")));
        Mockito.when(primaryAuthenticator.authenticate(Mockito.any()))
                .thenReturn(AuthenticateResponse.failedResponse);

        BasicPrincipal principal = BasicPrincipal.builder()
                .name(USER_NAME)
                .authenticator("corp_ldap")
                .build();
        Authenticator chainAuthenticator = Mockito.mock(Authenticator.class);
        Mockito.when(chainAuthenticator.canDeal(USER_NAME)).thenReturn(true);
        Mockito.when(chainAuthenticator.authenticate(Mockito.any()))
                .thenReturn(new AuthenticateResponse(true,
                        org.apache.doris.analysis.UserIdentity.createAnalyzedUserIdentWithIp(USER_NAME, REMOTE_IP),
                        true,
                        principal,
                        Collections.singleton("mapped_reader")));

        AuthenticatorManager manager = Mockito.spy(new AuthenticatorManager(AuthenticateType.DEFAULT.name()));
        setStaticField("authTypeAuthenticator", primaryAuthenticator);
        setStaticField("authTypeIdentifier", AuthenticateType.DEFAULT.name());
        Mockito.doReturn(chainAuthenticator).when(manager).getAuthenticationChainAuthenticator();

        QueryState state = new QueryState();
        ConnectContext context = mockContext(state);

        boolean result = manager.authenticate(context, USER_NAME, context.getMysqlChannel(),
                Mockito.mock(MysqlSerializer.class), Mockito.mock(MysqlAuthPacket.class),
                Mockito.mock(MysqlHandshakePacket.class));

        Assertions.assertTrue(result);
        Mockito.verify(context).setAuthenticatedPrincipal(principal);
        Mockito.verify(context).setAuthenticatedRoles(Collections.singleton("mapped_reader"));
    }

    @Test
    void testAuthenticateDoesNotFallbackWhenAuthenticationChainEmpty() throws Exception {
        Config.authentication_chain = "";

        Authenticator primaryAuthenticator = Mockito.mock(Authenticator.class);
        PasswordResolver primaryResolver = Mockito.mock(PasswordResolver.class);
        Mockito.when(primaryAuthenticator.canDeal(USER_NAME)).thenReturn(true);
        Mockito.when(primaryAuthenticator.getPasswordResolver()).thenReturn(primaryResolver);
        Mockito.when(primaryResolver.resolveAuthenticateRequest(Mockito.eq(USER_NAME), Mockito.any(), Mockito.any(),
                Mockito.any(), Mockito.any(), Mockito.any()))
                .thenReturn(authenticateRequest(new ClearPassword("secret")));
        Mockito.when(primaryAuthenticator.authenticate(Mockito.any()))
                .thenReturn(AuthenticateResponse.failedResponse);

        Authenticator chainAuthenticator = Mockito.mock(Authenticator.class);

        AuthenticatorManager manager = Mockito.spy(new AuthenticatorManager(AuthenticateType.DEFAULT.name()));
        setStaticField("authTypeAuthenticator", primaryAuthenticator);
        setStaticField("authTypeIdentifier", AuthenticateType.DEFAULT.name());
        Mockito.doReturn(chainAuthenticator).when(manager).getAuthenticationChainAuthenticator();

        QueryState state = Mockito.mock(QueryState.class);
        Mockito.when(state.getStateType()).thenReturn(QueryState.MysqlStateType.ERR);
        Mockito.when(state.toResponsePacket()).thenReturn(Mockito.mock(org.apache.doris.mysql.MysqlPacket.class));
        ConnectContext context = mockContext(state);

        boolean result = manager.authenticate(context, USER_NAME, context.getMysqlChannel(),
                Mockito.mock(MysqlSerializer.class), Mockito.mock(MysqlAuthPacket.class),
                Mockito.mock(MysqlHandshakePacket.class));

        Assertions.assertFalse(result);
        Mockito.verify(chainAuthenticator, Mockito.never()).authenticate(Mockito.any());
    }

    @Test
    void testAuthenticateReusesOidcTokenRequestForAuthenticationChain() throws Exception {
        Config.authentication_chain = "corp_oidc";

        Authenticator primaryAuthenticator = Mockito.mock(Authenticator.class);
        Mockito.when(primaryAuthenticator.canDeal(USER_NAME)).thenReturn(true);
        Mockito.when(primaryAuthenticator.getPasswordResolver()).thenReturn(new org.apache.doris.mysql.authenticate.password.ClearPasswordResolver());
        Mockito.when(primaryAuthenticator.authenticate(Mockito.any()))
                .thenReturn(AuthenticateResponse.failedResponse);

        Authenticator chainAuthenticator = Mockito.mock(Authenticator.class);
        Mockito.when(chainAuthenticator.canDeal(USER_NAME)).thenReturn(true);
        Mockito.when(chainAuthenticator.authenticate(Mockito.any()))
                .thenReturn(new AuthenticateResponse(true,
                        org.apache.doris.analysis.UserIdentity.createAnalyzedUserIdentWithIp(USER_NAME, REMOTE_IP),
                        true));

        AuthenticatorManager manager = Mockito.spy(new AuthenticatorManager(AuthenticateType.DEFAULT.name()));
        setStaticField("authTypeAuthenticator", primaryAuthenticator);
        setStaticField("authTypeIdentifier", AuthenticateType.DEFAULT.name());
        Mockito.doReturn(chainAuthenticator).when(manager).getAuthenticationChainAuthenticator();

        QueryState state = new QueryState();
        ConnectContext context = mockContext(state);
        Mockito.when(context.getMysqlChannel().isSslMode()).thenReturn(true);
        MysqlChannel channel = context.getMysqlChannel();
        Mockito.when(channel.fetchOnePacket()).thenReturn(clearTextResponse("oidc-token"));

        MysqlAuthPacket authPacket = Mockito.mock(MysqlAuthPacket.class);
        Mockito.when(authPacket.getPluginName()).thenReturn("authentication_openid_connect_client");
        Mockito.when(authPacket.getCapability()).thenReturn(org.apache.doris.mysql.MysqlCapability.SSL_CAPABILITY);

        boolean result = manager.authenticate(context, USER_NAME, channel,
                MysqlSerializer.newInstance(), authPacket, Mockito.mock(MysqlHandshakePacket.class));

        Assertions.assertTrue(result);
        ArgumentCaptor<AuthenticateRequest> requestCaptor = ArgumentCaptor.forClass(AuthenticateRequest.class);
        Mockito.verify(chainAuthenticator).authenticate(requestCaptor.capture());
        Assertions.assertEquals(CredentialType.OAUTH_TOKEN, requestCaptor.getValue().getCredentialType());
        Assertions.assertArrayEquals("oidc-token".getBytes(StandardCharsets.UTF_8),
                requestCaptor.getValue().getCredential());
    }

    @Test
    void testAuthenticateRejectsOidcJwtWithoutSslBeforeAuthentication() throws Exception {
        Authenticator primaryAuthenticator = Mockito.mock(Authenticator.class);
        PasswordResolver primaryResolver = Mockito.mock(PasswordResolver.class);
        Mockito.when(primaryAuthenticator.canDeal(USER_NAME)).thenReturn(true);
        Mockito.when(primaryAuthenticator.getPasswordResolver()).thenReturn(primaryResolver);
        Mockito.when(primaryResolver.resolveAuthenticateRequest(Mockito.eq(USER_NAME), Mockito.any(), Mockito.any(),
                Mockito.any(), Mockito.any(), Mockito.any()))
                .thenReturn(Optional.of(AuthenticateRequest.builder()
                        .userName(USER_NAME)
                        .password(new ClearPassword(OIDC_ID_TOKEN))
                        .remoteHost(REMOTE_IP)
                        .clientType("mysql")
                        .credentialType(CredentialType.OIDC_ID_TOKEN)
                        .credential(OIDC_ID_TOKEN.getBytes(StandardCharsets.UTF_8))
                        .build()));

        AuthenticatorManager manager = new AuthenticatorManager(AuthenticateType.DEFAULT.name());
        setStaticField("authTypeAuthenticator", primaryAuthenticator);
        setStaticField("authTypeIdentifier", AuthenticateType.DEFAULT.name());

        QueryState state = new QueryState();
        ConnectContext context = mockContext(state);
        MysqlAuthPacket authPacket = Mockito.mock(MysqlAuthPacket.class);
        Mockito.when(authPacket.getPluginName()).thenReturn(MysqlHandshakePacket.AUTH_PLUGIN_NAME);
        Mockito.when(authPacket.getCapability()).thenReturn(org.apache.doris.mysql.MysqlCapability.SSL_CAPABILITY);
        Mockito.when(authPacket.getAuthResponse()).thenReturn(OIDC_ID_TOKEN.getBytes(StandardCharsets.UTF_8));

        boolean result = manager.authenticate(context, USER_NAME, context.getMysqlChannel(),
                Mockito.mock(MysqlSerializer.class), authPacket, Mockito.mock(MysqlHandshakePacket.class));

        Assertions.assertFalse(result);
        Assertions.assertEquals(QueryState.MysqlStateType.ERR, state.getStateType());
        Assertions.assertEquals(ErrorCode.ERR_SECURE_TRANSPORT_REQUIRED, state.getErrorCode());
        Assertions.assertEquals("OIDC authentication requires TLS/SSL; reconnect with sslMode=REQUIRED",
                state.getErrorMessage());
        Mockito.verify(primaryAuthenticator, Mockito.never()).authenticate(Mockito.any());
    }

    @Test
    void testAuthenticateRejectsOidcJwtWithoutSslBeforeChainAuthentication() throws Exception {
        Config.authentication_chain = "corp_oidc";

        Authenticator primaryAuthenticator = Mockito.mock(Authenticator.class);
        PasswordResolver primaryResolver = Mockito.mock(PasswordResolver.class);
        Mockito.when(primaryAuthenticator.canDeal(USER_NAME)).thenReturn(true);
        Mockito.when(primaryAuthenticator.getPasswordResolver()).thenReturn(primaryResolver);
        Mockito.when(primaryResolver.resolveAuthenticateRequest(Mockito.eq(USER_NAME), Mockito.any(), Mockito.any(),
                Mockito.any(), Mockito.any(), Mockito.any()))
                .thenReturn(authenticateRequest(new NativePassword(new byte[] {1}, new byte[] {2})));
        Mockito.when(primaryAuthenticator.authenticate(Mockito.any()))
                .thenReturn(AuthenticateResponse.failedResponse);

        Authenticator chainAuthenticator = Mockito.mock(Authenticator.class);
        PasswordResolver chainResolver = Mockito.mock(PasswordResolver.class);
        Mockito.when(chainAuthenticator.canDeal(USER_NAME)).thenReturn(true);
        Mockito.when(chainAuthenticator.getPasswordResolver()).thenReturn(chainResolver);
        Mockito.when(chainResolver.resolveAuthenticateRequest(Mockito.eq(USER_NAME), Mockito.any(), Mockito.any(),
                Mockito.any(), Mockito.any(), Mockito.any()))
                .thenReturn(Optional.of(AuthenticateRequest.builder()
                        .userName(USER_NAME)
                        .password(new ClearPassword(OIDC_ID_TOKEN))
                        .remoteHost(REMOTE_IP)
                        .clientType("mysql")
                        .credentialType(CredentialType.OIDC_ID_TOKEN)
                        .credential(OIDC_ID_TOKEN.getBytes(StandardCharsets.UTF_8))
                        .build()));

        AuthenticatorManager manager = Mockito.spy(new AuthenticatorManager(AuthenticateType.DEFAULT.name()));
        setStaticField("authTypeAuthenticator", primaryAuthenticator);
        setStaticField("authTypeIdentifier", AuthenticateType.DEFAULT.name());
        Mockito.doReturn(chainAuthenticator).when(manager).getAuthenticationChainAuthenticator();

        QueryState state = new QueryState();
        ConnectContext context = mockContext(state);
        MysqlAuthPacket authPacket = Mockito.mock(MysqlAuthPacket.class);
        Mockito.when(authPacket.getPluginName()).thenReturn(MysqlHandshakePacket.AUTH_PLUGIN_NAME);
        Mockito.when(authPacket.getCapability()).thenReturn(org.apache.doris.mysql.MysqlCapability.DEFAULT_CAPABILITY);

        boolean result = manager.authenticate(context, USER_NAME, context.getMysqlChannel(),
                MysqlSerializer.newInstance(), authPacket, Mockito.mock(MysqlHandshakePacket.class));

        Assertions.assertFalse(result);
        Assertions.assertEquals(QueryState.MysqlStateType.ERR, state.getStateType());
        Assertions.assertEquals(ErrorCode.ERR_SECURE_TRANSPORT_REQUIRED, state.getErrorCode());
        Assertions.assertEquals("OIDC authentication requires TLS/SSL; reconnect with sslMode=REQUIRED",
                state.getErrorMessage());
        Mockito.verify(chainAuthenticator, Mockito.never()).authenticate(Mockito.any());
    }

    @Test
    void testAuthenticateFallsBackToAuthenticationChainWithResolverSwitch() throws Exception {
        Config.authentication_chain = "corp_ldap";

        Authenticator primaryAuthenticator = Mockito.mock(Authenticator.class);
        PasswordResolver primaryResolver = Mockito.mock(PasswordResolver.class);
        Mockito.when(primaryAuthenticator.canDeal(USER_NAME)).thenReturn(true);
        Mockito.when(primaryAuthenticator.getPasswordResolver()).thenReturn(primaryResolver);
        Mockito.when(primaryResolver.resolveAuthenticateRequest(Mockito.eq(USER_NAME), Mockito.any(), Mockito.any(),
                Mockito.any(), Mockito.any(), Mockito.any()))
                .thenReturn(authenticateRequest(new NativePassword(new byte[] {1}, new byte[] {2})));
        Mockito.when(primaryAuthenticator.authenticate(Mockito.any()))
                .thenReturn(AuthenticateResponse.failedResponse);

        Authenticator chainAuthenticator = Mockito.mock(Authenticator.class);
        PasswordResolver chainResolver = Mockito.mock(PasswordResolver.class);
        Mockito.when(chainAuthenticator.canDeal(USER_NAME)).thenReturn(true);
        Mockito.when(chainAuthenticator.getPasswordResolver()).thenReturn(chainResolver);
        Mockito.when(chainResolver.resolveAuthenticateRequest(Mockito.eq(USER_NAME), Mockito.any(), Mockito.any(),
                Mockito.any(), Mockito.any(), Mockito.any()))
                .thenReturn(authenticateRequest(new ClearPassword("secret")));
        Mockito.when(chainAuthenticator.authenticate(Mockito.any()))
                .thenReturn(new AuthenticateResponse(true,
                        org.apache.doris.analysis.UserIdentity.createAnalyzedUserIdentWithIp(USER_NAME, REMOTE_IP),
                        false));

        AuthenticatorManager manager = Mockito.spy(new AuthenticatorManager(AuthenticateType.DEFAULT.name()));
        setStaticField("authTypeAuthenticator", primaryAuthenticator);
        setStaticField("authTypeIdentifier", AuthenticateType.DEFAULT.name());
        Mockito.doReturn(chainAuthenticator).when(manager).getAuthenticationChainAuthenticator();

        QueryState state = new QueryState();
        ConnectContext context = mockContext(state);

        boolean result = manager.authenticate(context, USER_NAME, context.getMysqlChannel(),
                Mockito.mock(MysqlSerializer.class), Mockito.mock(MysqlAuthPacket.class),
                Mockito.mock(MysqlHandshakePacket.class));

        Assertions.assertTrue(result);
        Mockito.verify(chainResolver).resolveAuthenticateRequest(Mockito.eq(USER_NAME), Mockito.any(), Mockito.any(),
                Mockito.any(), Mockito.any(), Mockito.any());
        Mockito.verify(chainAuthenticator).authenticate(Mockito.any());
    }

    @Test
    void testAuthenticateFallsBackToAuthenticationChainWithOriginalOidcTokenAfterPrimaryResolverSwitch()
            throws Exception {
        Config.authentication_chain = "corp_oidc";

        byte[] originalOidcToken = "oidc-token".getBytes(StandardCharsets.UTF_8);
        byte[] nativePasswordResponse = "native-password-response".getBytes(StandardCharsets.UTF_8);

        Authenticator primaryAuthenticator = Mockito.mock(Authenticator.class);
        Mockito.when(primaryAuthenticator.canDeal(USER_NAME)).thenReturn(true);
        Mockito.when(primaryAuthenticator.getPasswordResolver()).thenReturn(new NativePasswordResolver());
        Mockito.when(primaryAuthenticator.authenticate(Mockito.any()))
                .thenReturn(AuthenticateResponse.failedResponse);

        Authenticator chainAuthenticator = Mockito.mock(Authenticator.class);
        Mockito.when(chainAuthenticator.canDeal(USER_NAME)).thenReturn(true);
        Mockito.when(chainAuthenticator.getPasswordResolver()).thenReturn(new ClearPasswordResolver());
        Mockito.when(chainAuthenticator.authenticate(Mockito.any()))
                .thenReturn(new AuthenticateResponse(true,
                        org.apache.doris.analysis.UserIdentity.createAnalyzedUserIdentWithIp(USER_NAME, REMOTE_IP),
                        true));

        AuthenticatorManager manager = Mockito.spy(new AuthenticatorManager(AuthenticateType.DEFAULT.name()));
        setStaticField("authTypeAuthenticator", primaryAuthenticator);
        setStaticField("authTypeIdentifier", AuthenticateType.DEFAULT.name());
        Mockito.doReturn(chainAuthenticator).when(manager).getAuthenticationChainAuthenticator();

        QueryState state = new QueryState();
        ConnectContext context = mockContext(state);
        Mockito.when(context.getMysqlChannel().isSslMode()).thenReturn(true);
        MysqlChannel channel = context.getMysqlChannel();
        Mockito.when(channel.fetchOnePacket())
                .thenReturn(ByteBuffer.wrap(nativePasswordResponse))
                .thenThrow(new AssertionError("fallback should reuse original OIDC token from auth packet"));

        MysqlAuthPacket authPacket = Mockito.mock(MysqlAuthPacket.class);
        AtomicReference<byte[]> authResponseRef = new AtomicReference<>(originalOidcToken.clone());
        Mockito.when(authPacket.getPluginName()).thenReturn("authentication_openid_connect_client");
        Mockito.when(authPacket.getCapability()).thenReturn(org.apache.doris.mysql.MysqlCapability.SSL_CAPABILITY);
        Mockito.when(authPacket.getAuthResponse()).thenAnswer(invocation -> authResponseRef.get());
        Mockito.doAnswer(invocation -> {
            byte[] authResponse = invocation.getArgument(0);
            authResponseRef.set(authResponse);
            return null;
        }).when(authPacket).setAuthResponse(Mockito.any());

        MysqlHandshakePacket handshakePacket = Mockito.mock(MysqlHandshakePacket.class);
        Mockito.when(handshakePacket.checkAuthPluginSameAsDoris(Mockito.anyString())).thenReturn(false);
        Mockito.when(handshakePacket.getAuthPluginData()).thenReturn(new byte[] {1, 2, 3});

        boolean result = manager.authenticate(context, USER_NAME, channel,
                MysqlSerializer.newInstance(), authPacket, handshakePacket);

        Assertions.assertTrue(result);
        ArgumentCaptor<AuthenticateRequest> requestCaptor = ArgumentCaptor.forClass(AuthenticateRequest.class);
        Mockito.verify(chainAuthenticator).authenticate(requestCaptor.capture());
        AuthenticateRequest chainRequest = requestCaptor.getValue();
        Assertions.assertEquals(CredentialType.OAUTH_TOKEN, chainRequest.getCredentialType());
        Assertions.assertArrayEquals(originalOidcToken, chainRequest.getCredential());
        Assertions.assertInstanceOf(ClearPassword.class, chainRequest.getPassword());
        Assertions.assertEquals("oidc-token", ((ClearPassword) chainRequest.getPassword()).getPassword());
        Mockito.verify(channel, Mockito.times(1)).fetchOnePacket();
    }

    @Test
    void testAuthenticateStoresOidcIdTokenAsDatasourceDelegatedCredential() throws Exception {
        Authenticator primaryAuthenticator = Mockito.mock(Authenticator.class);
        PasswordResolver primaryResolver = Mockito.mock(PasswordResolver.class);
        Mockito.when(primaryAuthenticator.canDeal(USER_NAME)).thenReturn(true);
        Mockito.when(primaryAuthenticator.getPasswordResolver()).thenReturn(primaryResolver);
        Mockito.when(primaryResolver.resolveAuthenticateRequest(Mockito.eq(USER_NAME), Mockito.any(), Mockito.any(),
                Mockito.any(), Mockito.any(), Mockito.any()))
                .thenReturn(Optional.of(AuthenticateRequest.builder()
                        .userName(USER_NAME)
                        .password(new ClearPassword(OIDC_ID_TOKEN))
                        .remoteHost(REMOTE_IP)
                        .clientType("mysql")
                        .credentialType(CredentialType.OIDC_ID_TOKEN)
                        .credential(OIDC_ID_TOKEN.getBytes(StandardCharsets.UTF_8))
                        .build()));
        long expiresAtMillis = 1_700_000_000_000L;
        AuthenticateResponse authenticateResponse = new AuthenticateResponse(true,
                org.apache.doris.analysis.UserIdentity.createAnalyzedUserIdentWithIp(USER_NAME, REMOTE_IP),
                false);
        authenticateResponse.setCredentialExpiresAtMillis(expiresAtMillis);
        Mockito.when(primaryAuthenticator.authenticate(Mockito.any())).thenReturn(authenticateResponse);

        AuthenticatorManager manager = new AuthenticatorManager(AuthenticateType.DEFAULT.name());
        setStaticField("authTypeAuthenticator", primaryAuthenticator);
        setStaticField("authTypeIdentifier", AuthenticateType.DEFAULT.name());

        QueryState state = new QueryState();
        ConnectContext context = mockContext(state);
        Mockito.when(context.getMysqlChannel().isSslMode()).thenReturn(true);
        MysqlAuthPacket authPacket = Mockito.mock(MysqlAuthPacket.class);
        Mockito.when(authPacket.getCapability()).thenReturn(org.apache.doris.mysql.MysqlCapability.SSL_CAPABILITY);

        boolean result = manager.authenticate(context, USER_NAME, context.getMysqlChannel(),
                MysqlSerializer.newInstance(), authPacket, Mockito.mock(MysqlHandshakePacket.class));

        Assertions.assertTrue(result);
        ArgumentCaptor<SessionContext> sessionContextCaptor = ArgumentCaptor.forClass(SessionContext.class);
        Mockito.verify(context).setSessionContext(sessionContextCaptor.capture());
        DelegatedCredential delegatedCredential = sessionContextCaptor.getValue().getDelegatedCredential().get();
        Assertions.assertEquals(DelegatedCredential.Type.ID_TOKEN, delegatedCredential.getType());
        Assertions.assertEquals(OIDC_ID_TOKEN, delegatedCredential.getToken());
        Assertions.assertTrue(delegatedCredential.getExpiresAtMillis().isPresent());
        Assertions.assertEquals(expiresAtMillis, delegatedCredential.getExpiresAtMillis().getAsLong());
    }

    @Test
    void testAuthenticateFallsBackToAuthenticationChainWhenLocalUserExists() throws Exception {
        Config.authentication_chain = "corp_ldap";
        Mockito.when(auth.doesUserExist(USER_NAME, REMOTE_IP)).thenReturn(true);

        Authenticator primaryAuthenticator = Mockito.mock(Authenticator.class);
        PasswordResolver primaryResolver = Mockito.mock(PasswordResolver.class);
        Mockito.when(primaryAuthenticator.canDeal(USER_NAME)).thenReturn(true);
        Mockito.when(primaryAuthenticator.getPasswordResolver()).thenReturn(primaryResolver);
        Mockito.when(primaryResolver.resolveAuthenticateRequest(Mockito.eq(USER_NAME), Mockito.any(), Mockito.any(),
                Mockito.any(), Mockito.any(), Mockito.any()))
                .thenReturn(authenticateRequest(new ClearPassword("secret")));
        Mockito.when(primaryAuthenticator.authenticate(Mockito.any()))
                .thenReturn(AuthenticateResponse.failedResponse);

        Authenticator chainAuthenticator = Mockito.mock(Authenticator.class);
        Mockito.when(chainAuthenticator.canDeal(USER_NAME)).thenReturn(true);
        Mockito.when(chainAuthenticator.authenticate(Mockito.any()))
                .thenReturn(new AuthenticateResponse(true,
                        org.apache.doris.analysis.UserIdentity.createAnalyzedUserIdentWithIp(USER_NAME, REMOTE_IP),
                        false));

        AuthenticatorManager manager = Mockito.spy(new AuthenticatorManager(AuthenticateType.DEFAULT.name()));
        setStaticField("authTypeAuthenticator", primaryAuthenticator);
        setStaticField("authTypeIdentifier", AuthenticateType.DEFAULT.name());
        Mockito.doReturn(chainAuthenticator).when(manager).getAuthenticationChainAuthenticator();

        QueryState state = new QueryState();
        ConnectContext context = mockContext(state);

        boolean result = manager.authenticate(context, USER_NAME, context.getMysqlChannel(),
                Mockito.mock(MysqlSerializer.class), Mockito.mock(MysqlAuthPacket.class),
                Mockito.mock(MysqlHandshakePacket.class));

        Assertions.assertTrue(result);
        Mockito.verify(chainAuthenticator).authenticate(Mockito.any());
        Mockito.verify(context).setIsTempUser(false);
    }

    @Test
    void testAuthenticateFallsBackToAuthenticationChainForLdapPrimaryWithoutUserExistenceGate() throws Exception {
        Config.authentication_chain = "corp_ldap";

        LdapManager ldapManager = Mockito.mock(LdapManager.class);
        Mockito.when(auth.getLdapManager()).thenReturn(ldapManager);
        Mockito.when(ldapManager.doesUserExist(USER_NAME)).thenReturn(true);

        Authenticator primaryAuthenticator = Mockito.mock(Authenticator.class);
        PasswordResolver primaryResolver = Mockito.mock(PasswordResolver.class);
        Mockito.when(primaryAuthenticator.canDeal(USER_NAME)).thenReturn(true);
        Mockito.when(primaryAuthenticator.getPasswordResolver()).thenReturn(primaryResolver);
        Mockito.when(primaryResolver.resolveAuthenticateRequest(Mockito.eq(USER_NAME), Mockito.any(), Mockito.any(),
                Mockito.any(), Mockito.any(), Mockito.any()))
                .thenReturn(authenticateRequest(new ClearPassword("secret")));
        Mockito.when(primaryAuthenticator.authenticate(Mockito.any()))
                .thenReturn(AuthenticateResponse.failedResponse);

        Authenticator chainAuthenticator = Mockito.mock(Authenticator.class);
        Mockito.when(chainAuthenticator.canDeal(USER_NAME)).thenReturn(true);
        Mockito.when(chainAuthenticator.authenticate(Mockito.any()))
                .thenReturn(new AuthenticateResponse(true,
                        org.apache.doris.analysis.UserIdentity.createAnalyzedUserIdentWithIp(USER_NAME, REMOTE_IP),
                        false));

        AuthenticatorManager manager = Mockito.spy(new AuthenticatorManager(AuthenticateType.LDAP.name()));
        setStaticField("authTypeAuthenticator", primaryAuthenticator);
        setStaticField("authTypeIdentifier", AuthenticateType.LDAP.name());
        Mockito.doReturn(chainAuthenticator).when(manager).getAuthenticationChainAuthenticator();

        QueryState state = new QueryState();
        ConnectContext context = mockContext(state);

        boolean result = manager.authenticate(context, USER_NAME, context.getMysqlChannel(),
                Mockito.mock(MysqlSerializer.class), Mockito.mock(MysqlAuthPacket.class),
                Mockito.mock(MysqlHandshakePacket.class));

        Assertions.assertTrue(result);
        Mockito.verify(ldapManager, Mockito.never()).doesUserExist(USER_NAME);
        Mockito.verify(chainAuthenticator).authenticate(Mockito.any());
    }

    @Test
    void testAuthenticateFallsBackToAuthenticationChainForCustomLegacyAuthenticator() throws Exception {
        Config.authentication_chain = "corp_ldap";
        Mockito.when(auth.doesUserExist(USER_NAME, REMOTE_IP)).thenReturn(true);

        Authenticator primaryAuthenticator = Mockito.mock(Authenticator.class);
        PasswordResolver primaryResolver = Mockito.mock(PasswordResolver.class);
        Mockito.when(primaryAuthenticator.canDeal(USER_NAME)).thenReturn(true);
        Mockito.when(primaryAuthenticator.getPasswordResolver()).thenReturn(primaryResolver);
        Mockito.when(primaryResolver.resolveAuthenticateRequest(Mockito.eq(USER_NAME), Mockito.any(), Mockito.any(),
                Mockito.any(), Mockito.any(), Mockito.any()))
                .thenReturn(authenticateRequest(new ClearPassword("secret")));
        Mockito.when(primaryAuthenticator.authenticate(Mockito.any()))
                .thenReturn(AuthenticateResponse.failedResponse);

        Authenticator chainAuthenticator = Mockito.mock(Authenticator.class);
        Mockito.when(chainAuthenticator.canDeal(USER_NAME)).thenReturn(true);
        Mockito.when(chainAuthenticator.authenticate(Mockito.any()))
                .thenReturn(new AuthenticateResponse(true,
                        org.apache.doris.analysis.UserIdentity.createAnalyzedUserIdentWithIp(USER_NAME, REMOTE_IP),
                        false));

        AuthenticatorManager manager = Mockito.spy(new AuthenticatorManager(AuthenticateType.DEFAULT.name()));
        setStaticField("authTypeAuthenticator", primaryAuthenticator);
        setStaticField("authTypeIdentifier", "mihayou--oidc");
        Mockito.doReturn(chainAuthenticator).when(manager).getAuthenticationChainAuthenticator();

        QueryState state = new QueryState();
        ConnectContext context = mockContext(state);

        boolean result = manager.authenticate(context, USER_NAME, context.getMysqlChannel(),
                Mockito.mock(MysqlSerializer.class), Mockito.mock(MysqlAuthPacket.class),
                Mockito.mock(MysqlHandshakePacket.class));

        Assertions.assertTrue(result);
        Mockito.verify(auth, Mockito.never()).doesUserExist(USER_NAME, REMOTE_IP);
        Mockito.verify(chainAuthenticator).authenticate(Mockito.any());
    }

    @Test
    void testAuthenticatePropagatesIOExceptionWhenSendingFailureResponse() throws Exception {
        Config.authentication_chain = "";

        Authenticator primaryAuthenticator = Mockito.mock(Authenticator.class);
        PasswordResolver primaryResolver = Mockito.mock(PasswordResolver.class);
        Mockito.when(primaryAuthenticator.canDeal(USER_NAME)).thenReturn(true);
        Mockito.when(primaryAuthenticator.getPasswordResolver()).thenReturn(primaryResolver);
        Mockito.when(primaryResolver.resolveAuthenticateRequest(Mockito.eq(USER_NAME), Mockito.any(), Mockito.any(),
                Mockito.any(), Mockito.any(), Mockito.any()))
                .thenReturn(authenticateRequest(new ClearPassword("secret")));
        Mockito.when(primaryAuthenticator.authenticate(Mockito.any()))
                .thenReturn(AuthenticateResponse.failedResponse);

        AuthenticatorManager manager = new AuthenticatorManager(AuthenticateType.DEFAULT.name());
        setStaticField("authTypeAuthenticator", primaryAuthenticator);
        setStaticField("authTypeIdentifier", AuthenticateType.DEFAULT.name());

        QueryState state = Mockito.mock(QueryState.class);
        Mockito.when(state.getStateType()).thenReturn(QueryState.MysqlStateType.ERR);
        ConnectContext context = mockContext(state);

        try (MockedStatic<MysqlProto> mysqlProto = Mockito.mockStatic(MysqlProto.class)) {
            mysqlProto.when(() -> MysqlProto.sendResponsePacket(context))
                    .thenThrow(new IOException("send failed"));

            IOException exception = Assertions.assertThrows(IOException.class, () ->
                    manager.authenticate(context, USER_NAME, context.getMysqlChannel(),
                            Mockito.mock(MysqlSerializer.class), Mockito.mock(MysqlAuthPacket.class),
                            Mockito.mock(MysqlHandshakePacket.class)));

            Assertions.assertEquals("send failed", exception.getMessage());
        }
    }

    private static void resetAuthenticatorManagerState() throws Exception {
        setStaticField("defaultAuthenticator", null);
        setStaticField("authTypeAuthenticator", null);
        setStaticField("authTypeIdentifier", null);
    }

    private ConnectContext mockContext(QueryState state) {
        ConnectContext context = Mockito.mock(ConnectContext.class);
        MysqlChannel channel = Mockito.mock(MysqlChannel.class);
        MysqlSerializer serializer = MysqlSerializer.newInstance();
        Mockito.when(context.getMysqlChannel()).thenReturn(channel);
        Mockito.when(context.getState()).thenReturn(state);
        Mockito.when(channel.getRemoteIp()).thenReturn(REMOTE_IP);
        Mockito.when(channel.getSerializer()).thenReturn(serializer);
        return context;
    }

    private static ByteBuffer clearTextResponse(String password) {
        return ByteBuffer.wrap((password + "\0").getBytes(StandardCharsets.UTF_8));
    }

    private Optional<AuthenticateRequest> authenticateRequest(
            org.apache.doris.mysql.authenticate.password.Password password) {
        return Optional.of(AuthenticateRequest.builder()
                .userName(USER_NAME)
                .password(password)
                .remoteHost(REMOTE_IP)
                .clientType("mysql")
                .build());
    }

    private static void setStaticField(String fieldName, Object value) throws Exception {
        Field field = AuthenticatorManager.class.getDeclaredField(fieldName);
        field.setAccessible(true);
        field.set(null, value);
    }

    @Test
    void testLockedAccountIsRefusedAfterAnyAuthenticatorAccepted() throws Exception {
        // ACCOUNT_LOCK is enforced at the common finish, so an LDAP / integration / plugin authenticator
        // that accepted the credential still cannot open a locked Doris account
        UserIdentity locked = UserIdentity.createAnalyzedUserIdentWithIp("alice", "%");
        Mockito.doThrow(new AuthenticationException(ErrorCode.ERR_ACCOUNT_HAS_BEEN_LOCKED, "alice", "%"))
                .when(auth).checkAccountLocked(locked);
        AuthenticatorManager manager = new AuthenticatorManager("password");
        ConnectContext context = new ConnectContext();
        try (MockedStatic<MysqlProto> mysqlProto = Mockito.mockStatic(MysqlProto.class)) {
            Assertions.assertFalse(manager.finishSuccessfulAuthentication(context, REMOTE_IP,
                    new AuthenticateResponse(true, locked), true));
            mysqlProto.verify(() -> MysqlProto.sendResponsePacket(context));
        }
        Assertions.assertEquals(QueryState.MysqlStateType.ERR, context.getState().getStateType());
        Assertions.assertTrue(context.getState().getErrorMessage().contains("Account is locked"),
                context.getState().getErrorMessage());
        Assertions.assertNull(context.getCurrentUserIdentity());

        // an account that is not locked finishes as before
        UserIdentity open = UserIdentity.createAnalyzedUserIdentWithIp("bob", "%");
        ConnectContext openContext = new ConnectContext();
        Assertions.assertTrue(manager.finishSuccessfulAuthentication(openContext, REMOTE_IP,
                new AuthenticateResponse(true, open), false));
        Assertions.assertEquals(open, openContext.getCurrentUserIdentity());
        Mockito.verify(auth).checkAccountLocked(open);
    }

    @Test
    void testCertificateOnlyLoginRunsTheSameLockCheck() throws Exception {
        // the certificate-only path returns before finishSuccessfulAuthentication, so it calls the
        // shared refusal directly: a locked account is refused with 3118 and nothing is applied
        UserIdentity locked = UserIdentity.createAnalyzedUserIdentWithIp("alice", "%");
        Mockito.doThrow(new AuthenticationException(ErrorCode.ERR_ACCOUNT_HAS_BEEN_LOCKED, "alice", "%"))
                .when(auth).checkAccountLocked(locked);
        AuthenticatorManager manager = new AuthenticatorManager("password");
        ConnectContext context = new ConnectContext();
        try (MockedStatic<MysqlProto> mysqlProto = Mockito.mockStatic(MysqlProto.class)) {
            Assertions.assertTrue(manager.refuseIfAccountLocked(context, locked));
            mysqlProto.verify(() -> MysqlProto.sendResponsePacket(context));
        }
        Assertions.assertEquals(QueryState.MysqlStateType.ERR, context.getState().getStateType());
        Assertions.assertTrue(context.getState().getErrorMessage().contains("Account is locked"),
                context.getState().getErrorMessage());
        Assertions.assertNull(context.getCurrentUserIdentity());

        UserIdentity open = UserIdentity.createAnalyzedUserIdentWithIp("bob", "%");
        ConnectContext openContext = new ConnectContext();
        Assertions.assertFalse(manager.refuseIfAccountLocked(openContext, open));
        Assertions.assertNotEquals(QueryState.MysqlStateType.ERR, openContext.getState().getStateType());
    }
}
