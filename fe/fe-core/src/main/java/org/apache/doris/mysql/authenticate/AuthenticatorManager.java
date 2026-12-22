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
import org.apache.doris.auth.certificate.CertificateAuthDecision;
import org.apache.doris.auth.certificate.CertificateRuntimeAuthFactory;
import org.apache.doris.auth.certificate.CertificateRuntimeAuthService;
import org.apache.doris.authentication.AuthenticationFailureType;
import org.apache.doris.authentication.AuthenticationTransportPolicy;
import org.apache.doris.authentication.CredentialType;
import org.apache.doris.catalog.Env;
import org.apache.doris.common.AuthenticationException;
import org.apache.doris.common.Config;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.common.util.ClassLoaderUtils;
import org.apache.doris.datasource.DelegatedCredential;
import org.apache.doris.datasource.SessionContext;
import org.apache.doris.mysql.MysqlAuthPacket;
import org.apache.doris.mysql.MysqlChannel;
import org.apache.doris.mysql.MysqlHandshakePacket;
import org.apache.doris.mysql.MysqlProto;
import org.apache.doris.mysql.MysqlSerializer;
import org.apache.doris.mysql.authenticate.integration.AuthenticationIntegrationAuthenticator;
import org.apache.doris.mysql.authenticate.password.ClearPassword;
import org.apache.doris.mysql.authenticate.password.Password;
import org.apache.doris.mysql.authenticate.plugin.AuthenticationPluginAuthenticator;
import org.apache.doris.mysql.privilege.Auth;
import org.apache.doris.mysql.privilege.AuthenticationProtocol;
import org.apache.doris.mysql.privilege.User;
import org.apache.doris.plugin.PropertiesUtils;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.QueryState;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Strings;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Properties;
import java.util.ServiceLoader;

/**
 * Shared login strategy with a MySQL adapter for the legacy credential exchanges and error packets.
 *
 * <p>The compatibility rules are:
 * <ul>
 *     <li>{@code password} remains an alias of {@code default}</li>
 *     <li>built-in and customer legacy {@link AuthenticatorFactory} implementations are resolved first</li>
 *     <li>authentication plugins are used as the fallback when no legacy factory matches</li>
 * </ul>
 */
public class AuthenticatorManager {
    private static final Logger LOG = LogManager.getLogger(AuthenticatorManager.class);
    private static final String OIDC_CLIENT_PLUGIN_NAME = "authentication_openid_connect_client";
    static final String OPERATIONAL_AUTHENTICATION_FAILURE_MESSAGE =
            "Authentication failed because no configured authentication method succeeded due to service "
                    + "or configuration issues; check FE logs for details";
    private static final CertificateRuntimeAuthService CERT_RUNTIME_AUTH_SERVICE =
            CertificateRuntimeAuthFactory.getInstance();

    private static volatile Authenticator defaultAuthenticator = null;
    private static volatile Authenticator authTypeAuthenticator = null;
    private static volatile String authTypeIdentifier = null;
    private final MysqlAuthPacketCredentialExtractor authPacketCredentialExtractor =
            new MysqlAuthPacketCredentialExtractor();

    public AuthenticatorManager(String type) {
        String normalizedType = normalizeAuthTypeIdentifier(type);
        LOG.info("Authenticate type: {}", normalizedType);
        defaultAuthenticator = new DefaultAuthenticator();
        if (authTypeAuthenticator == null || !normalizedType.equalsIgnoreCase(authTypeIdentifier)) {
            synchronized (AuthenticatorManager.class) {
                if (authTypeAuthenticator == null || !normalizedType.equalsIgnoreCase(authTypeIdentifier)) {
                    try {
                        authTypeAuthenticator = loadFactoriesByName(normalizedType);
                        authTypeIdentifier = normalizedType;
                    } catch (Exception e) {
                        if (!AuthenticateType.DEFAULT.name().equalsIgnoreCase(normalizedType)) {
                            throw new IllegalStateException("Failed to load authenticator by name: "
                                    + normalizedType, e);
                        }
                        LOG.warn("Failed to load authenticator by name: {}, using default authenticator",
                                normalizedType, e);
                        authTypeAuthenticator = defaultAuthenticator;
                        authTypeIdentifier = AuthenticateType.DEFAULT.name();
                    }
                }
            }
        }
    }

    /**
     * Normalize auth-type names so old config values keep their historical meaning.
     */
    private String normalizeAuthTypeIdentifier(String type) {
        if (type == null) {
            return AuthenticateType.DEFAULT.name();
        }
        if ("password".equalsIgnoreCase(type) || AuthenticateType.DEFAULT.name().equalsIgnoreCase(type)) {
            return AuthenticateType.DEFAULT.name();
        }
        if (AuthenticateType.LDAP.name().equalsIgnoreCase(type)) {
            return AuthenticateType.LDAP.name();
        }
        return type.toLowerCase();
    }


    /**
     * Preserve the old resolution order: legacy factories first, plugin authenticator second.
     */
    private Authenticator loadFactoriesByName(String identifier) throws Exception {
        Authenticator authenticator = loadLegacyFactoryByName(identifier);
        if (authenticator != null) {
            return authenticator;
        }
        return loadPluginFactoryByName(identifier);
    }

    private Authenticator loadLegacyFactoryByName(String identifier) throws Exception {
        ServiceLoader<AuthenticatorFactory> loader = ServiceLoader.load(AuthenticatorFactory.class);
        for (AuthenticatorFactory factory : loader) {
            LOG.info("Found Authenticator Plugin Factory: {}", factory.factoryIdentifier());
            if (factory.factoryIdentifier().equalsIgnoreCase(identifier)) {
                Properties properties = PropertiesUtils.loadAuthenticationConfigFile();
                return factory.create(properties);
            }
        }
        return loadCustomerFactories(identifier);
    }

    private Authenticator loadCustomerFactories(String identifier) throws Exception {
        List<AuthenticatorFactory> factories = ClassLoaderUtils.loadServicesFromDirectory(AuthenticatorFactory.class);
        if (factories.isEmpty()) {
            return null;
        }
        for (AuthenticatorFactory factory : factories) {
            LOG.info("Found Customer Authenticator Plugin Factory: {}", factory.factoryIdentifier());
            if (factory.factoryIdentifier().equalsIgnoreCase(identifier)) {
                Properties properties = PropertiesUtils.loadAuthenticationConfigFile();
                return factory.create(properties);
            }
        }
        return null;
    }

    private Authenticator loadPluginFactoryByName(String identifier) throws Exception {
        Properties properties = PropertiesUtils.loadAuthenticationConfigFile();
        return new AuthenticationPluginAuthenticator(identifier, properties);
    }

    public boolean authenticate(ConnectContext context,
                                String userName,
                                MysqlChannel channel,
                                MysqlSerializer serializer,
                                MysqlAuthPacket authPacket,
                                MysqlHandshakePacket handshakePacket) throws IOException {

        String remoteIp = context.getMysqlChannel().getRemoteIp();
        CertificateAuthDecision certDecision = CERT_RUNTIME_AUTH_SERVICE.authenticateLive(
                userName, remoteIp, channel.getClientCertificate());
        if (certDecision.isReject()) {
            context.getState().setError(ErrorCode.ERR_ACCESS_DENIED_ERROR,
                    certDecision.getErrorMessage() == null ? "TLS certificate verification failed"
                            : certDecision.getErrorMessage());
            MysqlProto.sendResponsePacket(context);
            return false;
        }
        if (certDecision.shouldSkipPasswordVerification()
                && Env.getCurrentEnv().getAuth().getAuthenticationBinding(userName, remoteIp) == null) {
            return finishSuccessfulAuthentication(context, remoteIp,
                    new AuthenticateResponse(true, certDecision.getUserIdentity()), false);
        }
        UserIdentity preferredUserIdentity = certDecision.isVerified() ? certDecision.getUserIdentity() : null;

        LoginCredentials credentials = new LoginCredentials(channel.isSslMode(),
                authenticator -> resolveAuthenticateRequest(authenticator, userName, context, channel, serializer,
                        authPacket, handshakePacket),
                (authenticator, primary) -> resolveAuthenticationChainRequest(authenticator, primary, context,
                        userName, channel, serializer, authPacket, handshakePacket));
        LoginResult result = authenticate(userName, remoteIp, preferredUserIdentity, credentials);
        if (result.status == LoginStatus.NO_REQUEST) {
            return false;
        }
        if (result.status == LoginStatus.AUTHENTICATOR_TLS_REQUIRED) {
            context.getState().setError(ErrorCode.ERR_SECURE_TRANSPORT_REQUIRED,
                    AuthenticationTransportPolicy.SECURE_TRANSPORT_REQUIRED);
            MysqlProto.sendResponsePacket(context);
            return false;
        }
        if (result.status == LoginStatus.TOKEN_TLS_REQUIRED) {
            setInsecureOidcTransportError(context);
        }
        if (result.response != null) {
            return finishSuccessfulAuthentication(context, result.remoteIp, result.response,
                    result.status == LoginStatus.CHAIN_SUCCESS);
        }
        return reportAuthenticationFailure(context, userName, result.remoteIp, result.password, result.failures);
    }

    /**
     * Authenticate a credential delivered by a single-step protocol. The secure transport flag
     * describes the actual connection, and is supplied by the server's protocol adapter.
     */
    public AuthenticateResponse authenticate(AuthenticateRequest request, boolean secureTransport) throws IOException {
        LoginCredentials credentials = new LoginCredentials(secureTransport,
                authenticator -> singleStepRequest(authenticator, request), this::singleStepRequest);
        LoginResult result = authenticate(request.getUserName(), request.getRemoteIp(), null, credentials);
        if (result.status == LoginStatus.AUTHENTICATOR_TLS_REQUIRED
                || result.status == LoginStatus.TOKEN_TLS_REQUIRED) {
            AuthenticationFailureSummary failure = AuthenticationFailureSummary.secureTransportRequired();
            logAuthenticationFailureSummary(request.getUserName(), result.remoteIp, Collections.singletonList(failure));
            return AuthenticateResponse.failed(failure);
        }
        if (result.status == LoginStatus.NO_REQUEST) {
            LOG.warn("Single-step authentication rejected from '{}': UNSUPPORTED_AUTHENTICATION_METHOD",
                    result.remoteIp);
            return AuthenticateResponse.failed(AuthenticationFailureSummary.forClientVisibleFailure(
                    AuthenticationFailureType.ACCESS_DENIED, "Authentication method is unavailable on this protocol",
                    "Authentication method is unavailable on this protocol"));
        }
        AuthenticateResponse response = result.response;
        if (response == null) {
            logAuthenticationFailureSummary(request.getUserName(), result.remoteIp, result.failures);
            if (!containsSensitiveFailure(result.failures)) {
                for (AuthenticationFailureSummary failure : result.failures) {
                    if (failure.hasClientVisibleMessage()) {
                        return AuthenticateResponse.failed(failure);
                    }
                }
            }
            if (containsOnlyOperationalFailures(result.failures)) {
                return AuthenticateResponse.failed(AuthenticationFailureSummary.forFailureType(
                        result.failures.get(0).getFailureType(), OPERATIONAL_AUTHENTICATION_FAILURE_MESSAGE));
            }
            return AuthenticateResponse.failedResponse;
        }

        ErrorCode policyError = validateSuccessfulAuthentication(response, result.remoteIp);
        if (policyError != null) {
            LOG.warn("Single-step authentication rejected from '{}': {}", result.remoteIp,
                    policyError == ErrorCode.ERR_ACCESS_DENIED_ERROR ? "AUTHENTICATION_BINDING_MISMATCH"
                            : policyError.name());
            return AuthenticateResponse.failedResponse;
        }
        if (Env.getCurrentEnv().getAuth().requiresCertificateAuth(response.getUserIdentity())) {
            LOG.warn("Single-step authentication rejected from '{}': CLIENT_CERTIFICATE_REQUIRED", result.remoteIp);
            return AuthenticateResponse.failedResponse;
        }
        if (Env.getCurrentEnv().getAuth().isSecureInitialization()) {
            try {
                Env.getCurrentEnv().getAuth().checkBootstrapAuthentication(
                        response.getUserIdentity(), result.remoteIp, AuthenticationProtocol.OTHER);
            } catch (AuthenticationException e) {
                LOG.warn("Single-step authentication rejected from '{}': {}", result.remoteIp, e.errorCode);
                return AuthenticateResponse.failedResponse;
            }
        }
        return response;
    }

    private Optional<AuthenticateRequest> singleStepRequest(Authenticator authenticator, AuthenticateRequest request) {
        return authenticator.acceptsSingleStepRequest() ? Optional.of(request) : Optional.empty();
    }

    private LoginResult authenticate(String userName, String remoteIp, UserIdentity preferredUserIdentity,
            LoginCredentials credentials) throws IOException {
        Authenticator primaryAuthenticator = chooseAuthenticator(userName, remoteIp);
        boolean boundAuthentication = primaryAuthenticator instanceof AuthenticationIntegrationAuthenticator
                && ((AuthenticationIntegrationAuthenticator) primaryAuthenticator).isBoundAuthentication();
        boolean requiresSecureTransport = primaryAuthenticator.requiresSecureTransport();
        if (boundAuthentication) {
            try {
                requiresSecureTransport = ((AuthenticationIntegrationAuthenticator) primaryAuthenticator)
                        .prepareBoundAuthentication();
            } catch (org.apache.doris.authentication.AuthenticationException e) {
                return new LoginResult(LoginStatus.REJECTED, null, remoteIp, null,
                        Collections.singletonList(AuthenticationFailureSummary.forException(e,
                                "Unable to resolve bound authentication integration")));
            }
        }
        if (requiresSecureTransport && !credentials.secureTransport) {
            return new LoginResult(LoginStatus.AUTHENTICATOR_TLS_REQUIRED, null, remoteIp, null,
                    Collections.emptyList());
        }

        Optional<AuthenticateRequest> primaryRequest = credentials.primary.resolve(primaryAuthenticator);
        if (!primaryRequest.isPresent()) {
            return new LoginResult(LoginStatus.NO_REQUEST, null, remoteIp, null, Collections.emptyList());
        }
        AuthenticateRequest request = primaryRequest.get();
        if (preferredUserIdentity != null) {
            request = request.withUserIdentity(preferredUserIdentity);
        }
        if (requiresSecureTokenTransport(request, credentials)) {
            return new LoginResult(LoginStatus.TOKEN_TLS_REQUIRED, null, request.getRemoteIp(),
                    request.getPassword(), Collections.emptyList());
        }
        AuthenticateResponse response = authenticateWith(primaryAuthenticator,
                request.withSecureTransport(credentials.secureTransport));
        if (response.isSuccess()) {
            return new LoginResult(LoginStatus.PRIMARY_SUCCESS, response, request.getRemoteIp(), null,
                    Collections.emptyList());
        }
        List<AuthenticationFailureSummary> failures = new ArrayList<>();
        addFailureSummary(failures, response);

        if (!boundAuthentication) {
            LoginResult fallback = tryAuthenticationChainFallback(userName, request, credentials, failures);
            if (fallback != null) {
                return fallback;
            }
        }
        return new LoginResult(LoginStatus.REJECTED, null, request.getRemoteIp(), request.getPassword(), failures);
    }

    @FunctionalInterface
    private interface PrimaryCredentialResolver {
        Optional<AuthenticateRequest> resolve(Authenticator authenticator) throws IOException;
    }

    @FunctionalInterface
    private interface ChainCredentialResolver {
        Optional<AuthenticateRequest> resolve(Authenticator authenticator, AuthenticateRequest primary)
                throws IOException;
    }

    private static final class LoginCredentials {
        private final boolean secureTransport;
        private final PrimaryCredentialResolver primary;
        private final ChainCredentialResolver chain;

        private LoginCredentials(boolean secureTransport, PrimaryCredentialResolver primary,
                ChainCredentialResolver chain) {
            this.secureTransport = secureTransport;
            this.primary = primary;
            this.chain = chain;
        }
    }

    private enum LoginStatus {
        PRIMARY_SUCCESS, CHAIN_SUCCESS, REJECTED, NO_REQUEST, AUTHENTICATOR_TLS_REQUIRED, TOKEN_TLS_REQUIRED
    }

    private static final class LoginResult {
        private final LoginStatus status;
        private final AuthenticateResponse response;
        private final String remoteIp;
        private final Password password;
        private final List<AuthenticationFailureSummary> failures;

        private LoginResult(LoginStatus status, AuthenticateResponse response, String remoteIp,
                Password password, List<AuthenticationFailureSummary> failures) {
            this.status = status;
            this.response = response;
            this.remoteIp = remoteIp;
            this.password = password;
            this.failures = failures;
        }
    }

    Authenticator chooseAuthenticator(String userName, String remoteIp) {
        User binding = Env.getCurrentEnv().getAuth().getAuthenticationBinding(userName, remoteIp);
        if (binding != null) {
            return new AuthenticationIntegrationAuthenticator(binding);
        }
        Authenticator primaryAuthenticator = authTypeAuthenticator;
        return primaryAuthenticator.canDeal(userName) ? primaryAuthenticator : defaultAuthenticator;
    }

    Authenticator getAuthenticationChainAuthenticator() {
        return new AuthenticationIntegrationAuthenticator(Config.authentication_chain, "authentication_chain");
    }

    public static void applyAuthenticateResponse(ConnectContext context, String remoteIp,
            AuthenticateResponse response) {
        context.setCurrentUserIdentity(response.getUserIdentity());
        context.setPasswordResetRequired(response.isPasswordResetRequired());
        context.setRemoteIP(remoteIp);
        context.setIsTempUser(response.isTemp());
        context.setAuthenticatedPrincipal(response.getPrincipal());
        context.setAuthenticatedRoles(response.getAuthenticatedRoles());
        context.setSessionContext(SessionContext.of(response.getDelegatedCredential()));
    }

    private Optional<AuthenticateRequest> resolveAuthenticateRequest(Authenticator authenticator,
            String userName,
            ConnectContext context,
            MysqlChannel channel,
            MysqlSerializer serializer,
            MysqlAuthPacket authPacket,
            MysqlHandshakePacket handshakePacket) throws IOException {
        return authenticator.getPasswordResolver().resolveAuthenticateRequest(userName, context, channel, serializer,
                authPacket, handshakePacket);
    }

    private AuthenticateResponse authenticateWith(Authenticator authenticator,
            AuthenticateRequest request) throws IOException {
        AuthenticateResponse response = authenticator.authenticate(request);
        attachDelegatedCredential(response, request);
        return response;
    }

    private void attachDelegatedCredential(AuthenticateResponse response, AuthenticateRequest request) {
        if (!response.isSuccess() || request.getCredential() == null || response.getDelegatedCredential() != null) {
            return;
        }
        DelegatedCredential.Type type = delegatedCredentialType(request.getCredentialType());
        if (type == null) {
            return;
        }
        OptionalLong expiresAtMillis = response.getCredentialExpiresAtMillis();
        response.setDelegatedCredential(new DelegatedCredential(type,
                new String(request.getCredential(), StandardCharsets.UTF_8), expiresAtMillis));
    }

    private DelegatedCredential.Type delegatedCredentialType(String credentialType) {
        if (CredentialType.OAUTH_TOKEN.equals(credentialType)) {
            return DelegatedCredential.Type.ACCESS_TOKEN;
        }
        if (CredentialType.OIDC_ID_TOKEN.equals(credentialType)) {
            return DelegatedCredential.Type.ID_TOKEN;
        }
        if (CredentialType.JWT_TOKEN.equals(credentialType)) {
            return DelegatedCredential.Type.JWT;
        }
        if (CredentialType.SAML_ASSERTION.equals(credentialType)) {
            return DelegatedCredential.Type.SAML;
        }
        return null;
    }

    /**
     * ACCOUNT_LOCK, enforced after ANY authentication succeeded -- local password, LDAP, an
     * authentication integration or plugin, or a client certificate -- so none of them can open a
     * locked Doris account (the local-password path also checks it inside the password policy).
     * Returns the account policy error, or null when the authenticated identity may log in.
     */
    private ErrorCode validateSuccessfulAuthentication(AuthenticateResponse response, String remoteIp) {
        Auth auth = Env.getCurrentEnv().getAuth();
        User binding = auth.getAuthenticationBinding(response.getUserIdentity().getQualifiedUser(), remoteIp);
        if ((binding == null && (response.getAuthenticationIntegration() != null
                || auth.isAuthenticationBound(response.getUserIdentity())))
                || (binding != null && (!binding.getUserIdentity().equals(response.getUserIdentity())
                || response.isTemp()
                || !binding.getAuthIntegration().equals(response.getAuthenticationIntegration())
                || !java.util.Objects.equals(binding.getAuthIdentity(), response.getBoundIdentity())))) {
            return ErrorCode.ERR_ACCESS_DENIED_ERROR;
        }
        return checkAccountLock(response.getUserIdentity());
    }

    private ErrorCode checkAccountLock(UserIdentity userIdentity) {
        try {
            Env.getCurrentEnv().getAuth().checkAccountLocked(userIdentity);
            return null;
        } catch (AuthenticationException e) {
            return ErrorCode.ERR_ACCOUNT_HAS_BEEN_LOCKED;
        }
    }

    @VisibleForTesting
    boolean refuseIfAccountLocked(ConnectContext context, UserIdentity userIdentity) throws IOException {
        if (checkAccountLock(userIdentity) == null) {
            return false;
        }
        reportAccountLocked(context, userIdentity);
        return true;
    }

    private void reportAccountLocked(ConnectContext context, UserIdentity userIdentity) throws IOException {
        context.getState().setError(ErrorCode.ERR_ACCOUNT_HAS_BEEN_LOCKED,
                ErrorCode.ERR_ACCOUNT_HAS_BEEN_LOCKED.formatErrorMsg(userIdentity.getQualifiedUser(),
                        userIdentity.getHost()));
        MysqlProto.sendResponsePacket(context);
    }

    @VisibleForTesting
    boolean finishSuccessfulAuthentication(ConnectContext context, String remoteIp,
            AuthenticateResponse response, boolean setOkState) throws IOException {
        ErrorCode error = validateSuccessfulAuthentication(response, remoteIp);
        if (error == ErrorCode.ERR_ACCESS_DENIED_ERROR) {
            return reportAuthenticationFailure(context, response.getUserIdentity().getQualifiedUser(), remoteIp,
                    null, Collections.emptyList());
        }
        if (error == ErrorCode.ERR_ACCOUNT_HAS_BEEN_LOCKED) {
            reportAccountLocked(context, response.getUserIdentity());
            return false;
        }
        if (Env.getCurrentEnv().getAuth().isSecureInitialization()) {
            try {
                AuthenticationProtocol protocol = AuthenticationProtocol.MYSQL;
                if (context.getMysqlChannel().hasProxyProtocol()) {
                    protocol = AuthenticationProtocol.PROXIED_MYSQL;
                }
                boolean resetRequired = Env.getCurrentEnv().getAuth().checkBootstrapAuthentication(
                        response.getUserIdentity(), remoteIp, protocol);
                response.setPasswordResetRequired(response.isPasswordResetRequired() || resetRequired);
            } catch (AuthenticationException e) {
                context.getState().setError(e.errorCode, e.getMessage());
                MysqlProto.sendResponsePacket(context);
                return false;
            }
        }
        if (setOkState) {
            context.getState().setOk();
        }
        applyAuthenticateResponse(context, remoteIp, response);
        return true;
    }

    private LoginResult tryAuthenticationChainFallback(String userName, AuthenticateRequest primaryRequest,
            LoginCredentials credentials, List<AuthenticationFailureSummary> failures) throws IOException {
        if (AuthenticationIntegrationAuthenticator.parseAuthenticationChain(Config.authentication_chain).isEmpty()) {
            return null;
        }

        Authenticator chainAuthenticator;
        try {
            chainAuthenticator = getAuthenticationChainAuthenticator();
        } catch (RuntimeException e) {
            LOG.warn("Failed to initialize authentication_chain fallback authenticator: {}", e.getMessage(), e);
            failures.add(AuthenticationFailureSummary.forFailureType(AuthenticationFailureType.MISCONFIGURED,
                    "Failed to initialize authentication_chain fallback authenticator: " + e.getMessage()));
            return null;
        }
        if (!chainAuthenticator.canDeal(userName)) {
            return null;
        }

        Optional<AuthenticateRequest> resolved = credentials.chain.resolve(chainAuthenticator, primaryRequest);
        if (!resolved.isPresent()) {
            return null;
        }
        AuthenticateRequest chainRequest = resolved.get();
        if (requiresSecureTokenTransport(chainRequest, credentials)) {
            return new LoginResult(LoginStatus.TOKEN_TLS_REQUIRED, null, primaryRequest.getRemoteIp(),
                    primaryRequest.getPassword(), failures);
        }
        LOG.info("Try authentication_chain fallback for user '{}'", userName);
        AuthenticateResponse response = authenticateWith(chainAuthenticator,
                chainRequest.withSecureTransport(credentials.secureTransport));
        if (response.isSuccess()) {
            return new LoginResult(LoginStatus.CHAIN_SUCCESS, response, primaryRequest.getRemoteIp(), null,
                    Collections.emptyList());
        }
        addFailureSummary(failures, response);
        return null;
    }

    private boolean requiresSecureTokenTransport(AuthenticateRequest request, LoginCredentials credentials) {
        String type = request.getCredentialType();
        return !credentials.secureTransport && (CredentialType.OIDC_ID_TOKEN.equalsIgnoreCase(type)
                || CredentialType.OAUTH_TOKEN.equalsIgnoreCase(type)
                || CredentialType.JWT_TOKEN.equalsIgnoreCase(type));
    }

    private void setInsecureOidcTransportError(ConnectContext context) {
        context.getState().setError(ErrorCode.ERR_SECURE_TRANSPORT_REQUIRED,
                "OIDC authentication requires TLS/SSL; reconnect with sslMode=REQUIRED");
    }

    private Optional<AuthenticateRequest> resolveAuthenticationChainRequest(Authenticator authenticator,
            AuthenticateRequest primary, ConnectContext context, String userName, MysqlChannel channel,
            MysqlSerializer serializer, MysqlAuthPacket authPacket, MysqlHandshakePacket handshakePacket)
            throws IOException {
        AuthenticateRequest normalized = normalizeAuthenticationChainRequest(userName, channel, authPacket, primary);
        if (CredentialType.CLEAR_TEXT_PASSWORD.equals(normalized.getCredentialType())
                || normalized.getPassword() instanceof ClearPassword) {
            return Optional.of(normalized);
        }
        if (!channel.isSslMode() && authenticator instanceof AuthenticationIntegrationAuthenticator
                && ((AuthenticationIntegrationAuthenticator) authenticator).requiresTlsForClearPasswordExchange()) {
            // Try the existing credential without asking the client to send a new clear credential.
            return Optional.of(normalized);
        }
        return resolveAuthenticateRequest(authenticator, userName, context, channel, serializer, authPacket,
                handshakePacket);
    }

    private AuthenticateRequest normalizeAuthenticationChainRequest(String userName, MysqlChannel channel,
            MysqlAuthPacket authPacket, AuthenticateRequest primaryRequest) {
        Optional<AuthenticateRequest> authPacketRequest =
                authPacketCredentialExtractor.extractAuthenticateRequest(userName, channel, authPacket);
        if (authPacketRequest.isPresent()) {
            return authPacketRequest.get();
        }
        if (!OIDC_CLIENT_PLUGIN_NAME.equals(authPacket.getPluginName())
                || !(primaryRequest.getPassword() instanceof ClearPassword)) {
            return primaryRequest;
        }
        ClearPassword clearPassword = (ClearPassword) primaryRequest.getPassword();
        return AuthenticateRequest.builder()
                .userName(primaryRequest.getUserName())
                .password(clearPassword)
                .remoteHost(primaryRequest.getRemoteHost())
                .remotePort(primaryRequest.getRemotePort())
                .clientType(primaryRequest.getClientType())
                .credentialType(CredentialType.OAUTH_TOKEN)
                .credential(clearPassword.getPassword().getBytes(StandardCharsets.UTF_8))
                .properties(primaryRequest.getProperties())
                .build();
    }

    private boolean reportAuthenticationFailure(ConnectContext context, String userName, String remoteIp,
            Password password, List<AuthenticationFailureSummary> failureSummaries) throws IOException {
        logAuthenticationFailureSummary(userName, remoteIp, failureSummaries);
        ensureAuthenticationErrorReported(context, userName, remoteIp, password, failureSummaries);
        if (context.getState().getStateType() == QueryState.MysqlStateType.ERR) {
            MysqlProto.sendResponsePacket(context);
        }
        return false;
    }

    private void ensureAuthenticationErrorReported(ConnectContext context, String userName, String remoteIp,
            Password password, List<AuthenticationFailureSummary> failureSummaries) {
        Optional<AuthenticationFailureSummary> clientVisibleFailure = findClientVisibleFailure(failureSummaries);
        if (clientVisibleFailure.isPresent() && shouldExposeClientVisibleFailureMessage(context, failureSummaries)) {
            AuthenticationFailureSummary failure = clientVisibleFailure.get();
            ErrorCode errorCode = failure.isSecureTransportRequired()
                    ? ErrorCode.ERR_SECURE_TRANSPORT_REQUIRED : ErrorCode.ERR_UNKNOWN_ERROR;
            context.getState().setError(errorCode, failure.getClientVisibleMessage());
            return;
        }
        if (context.getState().getStateType() == QueryState.MysqlStateType.ERR) {
            return;
        }
        if (containsOnlyOperationalFailures(failureSummaries)) {
            context.getState().setError(ErrorCode.ERR_UNKNOWN_ERROR, OPERATIONAL_AUTHENTICATION_FAILURE_MESSAGE);
            return;
        }
        context.getState().setError(ErrorCode.ERR_ACCESS_DENIED_ERROR,
                ErrorCode.ERR_ACCESS_DENIED_ERROR.formatErrorMsg(userName, remoteIp,
                        hasPassword(password) ? "YES" : "NO"));
    }

    private void addFailureSummary(List<AuthenticationFailureSummary> failureSummaries, AuthenticateResponse response) {
        if (response == null || response.getFailureSummary() == null) {
            return;
        }
        failureSummaries.add(response.getFailureSummary());
    }

    private Optional<AuthenticationFailureSummary> findClientVisibleFailure(
            List<AuthenticationFailureSummary> failureSummaries) {
        for (AuthenticationFailureSummary failureSummary : failureSummaries) {
            if (failureSummary.hasClientVisibleMessage()) {
                return Optional.of(failureSummary);
            }
        }
        return Optional.empty();
    }

    private boolean containsSensitiveFailure(List<AuthenticationFailureSummary> failureSummaries) {
        for (AuthenticationFailureSummary failureSummary : failureSummaries) {
            if (failureSummary.isSensitiveToClient()) {
                return true;
            }
        }
        return false;
    }

    private boolean shouldExposeClientVisibleFailureMessage(ConnectContext context,
            List<AuthenticationFailureSummary> failureSummaries) {
        if (containsSensitiveFailure(failureSummaries)) {
            return false;
        }
        if (context.getState().getStateType() != QueryState.MysqlStateType.ERR) {
            return true;
        }
        return ErrorCode.ERR_ACCESS_DENIED_ERROR.equals(context.getState().getErrorCode());
    }

    private boolean containsOnlyOperationalFailures(List<AuthenticationFailureSummary> failureSummaries) {
        if (failureSummaries.isEmpty()) {
            return false;
        }
        for (AuthenticationFailureSummary failureSummary : failureSummaries) {
            if (failureSummary.isSensitiveToClient() || !failureSummary.isOperationalFailure()) {
                return false;
            }
        }
        return true;
    }

    private void logAuthenticationFailureSummary(String userName, String remoteIp,
            List<AuthenticationFailureSummary> failureSummaries) {
        if (failureSummaries.isEmpty()) {
            return;
        }
        // Provider exception messages can contain credentials. Log only the failure categories.
        LOG.warn("Authentication failed for user '{}' from '{}'. Failure summary: {}",
                userName, remoteIp, failureSummaries.stream().map(AuthenticationFailureSummary::getDiagnosticCode)
                        .collect(java.util.stream.Collectors.toList()));
    }

    private boolean hasPassword(Password password) {
        if (password == null) {
            return false;
        }
        if (password instanceof ClearPassword) {
            return !Strings.isNullOrEmpty(((ClearPassword) password).getPassword());
        }
        return true;
    }
}
