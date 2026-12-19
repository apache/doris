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

package org.apache.doris.authentication.handler;

import org.apache.doris.authentication.AuthenticationException;
import org.apache.doris.authentication.AuthenticationFailureType;
import org.apache.doris.authentication.AuthenticationIntegration;
import org.apache.doris.authentication.AuthenticationRequest;
import org.apache.doris.authentication.AuthenticationResult;
import org.apache.doris.authentication.BasicPrincipal;
import org.apache.doris.authentication.CredentialType;
import org.apache.doris.authentication.rolemapping.RoleMappingEvaluator;
import org.apache.doris.authentication.spi.AuthenticationPlugin;
import org.apache.doris.authentication.spi.AuthenticationPluginFactory;
import org.apache.doris.extension.loader.ClassLoadingPolicy;
import org.apache.doris.extension.loader.DirectoryPluginRuntimeManager;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.MockitoAnnotations;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Unit tests for {@link AuthenticationService}.
 */
@DisplayName("AuthenticationService Unit Tests")
class AuthenticationServiceTest {

    @Mock
    private IntegrationRegistry integrationRegistry;

    @Mock
    private AuthenticationPluginManager pluginManager;

    @Mock
    private BindingResolver bindingResolver;

    @Mock
    private AuthenticationPlugin plugin;

    @Mock
    private RoleMappingEvaluator roleMappingEvaluator;

    private AuthenticationService service;
    private AuthenticationIntegration testIntegration;
    private AuthenticationRequest testRequest;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);

        testIntegration = AuthenticationIntegration.builder()
                .name("test_integration")
                .type("password")
                .properties(new HashMap<>())
                .build();

        testRequest = AuthenticationRequest.builder()
                .username("alice")
                .credentialType(CredentialType.CLEAR_TEXT_PASSWORD)
                .credential("password".getBytes(StandardCharsets.UTF_8))
                .build();
    }

    // ==================== Constructor Tests ====================

    @Nested
    @DisplayName("Constructor Tests")
    class ConstructorTests {

        @Test
        @DisplayName("UT-SVC-C-001: Minimal constructor with required dependencies")
        void testMinimalConstructor() {
            service = new AuthenticationService(integrationRegistry, pluginManager, bindingResolver);

            Assertions.assertNotNull(service);
            Assertions.assertEquals(integrationRegistry, service.getIntegrationRegistry());
            Assertions.assertEquals(pluginManager, service.getPluginManager());
            Assertions.assertEquals(bindingResolver, service.getBindingResolver());
        }

        @Test
        @DisplayName("UT-SVC-C-003: Constructor with null integrationRegistry throws NPE")
        void testConstructor_NullIntegrationRegistry() {
            Assertions.assertThrows(NullPointerException.class, () ->
                    new AuthenticationService(null, pluginManager, bindingResolver));
        }

        @Test
        @DisplayName("UT-SVC-C-004: Constructor with null pluginManager throws NPE")
        void testConstructor_NullPluginManager() {
            Assertions.assertThrows(NullPointerException.class, () ->
                    new AuthenticationService(integrationRegistry, null, bindingResolver));
        }

        @Test
        @DisplayName("UT-SVC-C-005: Constructor with null bindingResolver throws NPE")
        void testConstructor_NullBindingResolver() {
            Assertions.assertThrows(NullPointerException.class, () ->
                    new AuthenticationService(integrationRegistry, pluginManager, null));
        }

        @Test
        @DisplayName("UT-SVC-C-006: Constructor uses defaults for optional dependencies")
        void testConstructor_DefaultsForOptionalDeps() {
            service = new AuthenticationService(integrationRegistry, pluginManager, bindingResolver);

            // Service should work with default implementations
            Assertions.assertNotNull(service);
        }
    }

    // ==================== Authentication Tests ====================

    @Nested
    @DisplayName("Authentication Flow Tests")
    class AuthenticationFlowTests {

        @BeforeEach
        void setUp() {
            service = new AuthenticationService(
                    integrationRegistry, pluginManager, bindingResolver);
        }

        @Test
        @DisplayName("UT-SVC-A-001: Successful authentication flow")
        void testAuthenticate_Success() throws AuthenticationException {
            // Given
            BasicPrincipal principal = BasicPrincipal.builder()
                    .name("alice")
                    .authenticator("test_integration")
                    .build();

            long expiresAtMillis = 1_700_000_000_000L;
            AuthenticationResult successResult = AuthenticationResult.success(principal, expiresAtMillis);

            Mockito.when(bindingResolver.resolveCandidates(Mockito.eq("alice"), Mockito.any()))
                    .thenReturn(Collections.singletonList(testIntegration));
            stubPlugin(testIntegration, plugin);
            Mockito.when(plugin.supports(Mockito.any())).thenReturn(true);
            Mockito.when(plugin.authenticate(Mockito.any(), Mockito.eq(testIntegration))).thenReturn(successResult);
            // When
            AuthenticationResult result = service.authenticate(testRequest);

            // Then
            Assertions.assertNotNull(result);
            Assertions.assertTrue(result.isSuccess());
            Mockito.verify(plugin).authenticate(Mockito.any(), Mockito.eq(testIntegration));
        }

        @Test
        @DisplayName("UT-SVC-A-001A: Success path evaluates granted roles")
        void testAuthenticate_SuccessEvaluatesGrantedRoles() throws AuthenticationException {
            service = new AuthenticationService(
                    integrationRegistry, pluginManager, bindingResolver, roleMappingEvaluator);

            BasicPrincipal principal = BasicPrincipal.builder()
                    .name("alice")
                    .authenticator("test_integration")
                    .build();

            long expiresAtMillis = 1_700_000_000_000L;
            AuthenticationResult successResult = AuthenticationResult.success(principal, expiresAtMillis);

            Mockito.when(bindingResolver.resolveCandidates(Mockito.eq("alice"), Mockito.any()))
                    .thenReturn(Collections.singletonList(testIntegration));
            stubPlugin(testIntegration, plugin);
            Mockito.when(plugin.supports(Mockito.any())).thenReturn(true);
            Mockito.when(plugin.authenticate(Mockito.any(), Mockito.eq(testIntegration))).thenReturn(successResult);
            Mockito.when(roleMappingEvaluator.evaluate(testIntegration, principal)).thenReturn(Set.of("admin", "analyst"));

            AuthenticationResult result = service.authenticate(testRequest);

            Assertions.assertTrue(result.isSuccess());
            Assertions.assertEquals(Set.of("admin", "analyst"), result.getGrantedRoles());
            Assertions.assertTrue(result.getCredentialExpiresAtMillis().isPresent());
            Assertions.assertEquals(expiresAtMillis, result.getCredentialExpiresAtMillis().getAsLong());
            Mockito.verify(roleMappingEvaluator).evaluate(testIntegration, principal);
        }

        @Test
        @DisplayName("UT-SVC-A-001B: Default constructor ignores inline role mapping properties")
        void testAuthenticate_DefaultConstructorIgnoresInlineRoleMappingProperties() throws AuthenticationException {
            HashMap<String, String> properties = new HashMap<>();
            properties.put("role_mapping.rule.oncall.condition", "true");
            properties.put("role_mapping.rule.oncall.roles", "admin");
            testIntegration = AuthenticationIntegration.builder()
                    .name("test_integration")
                    .type("password")
                    .properties(properties)
                    .build();
            service = new AuthenticationService(integrationRegistry, pluginManager, bindingResolver);

            BasicPrincipal principal = BasicPrincipal.builder()
                    .name("alice")
                    .authenticator("test_integration")
                    .build();
            AuthenticationResult successResult = AuthenticationResult.success(principal);

            Mockito.when(bindingResolver.resolveCandidates(Mockito.eq("alice"), Mockito.any()))
                    .thenReturn(Collections.singletonList(testIntegration));
            stubPlugin(testIntegration, plugin);
            Mockito.when(plugin.supports(Mockito.any())).thenReturn(true);
            Mockito.when(plugin.authenticate(Mockito.any(), Mockito.eq(testIntegration))).thenReturn(successResult);

            AuthenticationResult result = service.authenticate(testRequest);

            Assertions.assertTrue(result.isSuccess());
            Assertions.assertEquals(Collections.emptySet(), result.getGrantedRoles());
        }

        @Test
        @DisplayName("UT-SVC-A-002: Authentication with null request throws exception")
        void testAuthenticate_NullRequest() {
            Assertions.assertThrows(AuthenticationException.class, () ->
                    service.authenticate(null));
        }

        @Test
        @DisplayName("UT-SVC-A-003: No candidates available throws exception")
        void testAuthenticate_NoCandidates() throws AuthenticationException {
            Mockito.when(bindingResolver.resolveCandidates(Mockito.any(), Mockito.any()))
                    .thenReturn(Collections.emptyList());

            AuthenticationException ex = Assertions.assertThrows(AuthenticationException.class, () ->
                    service.authenticate(testRequest));

            Assertions.assertTrue(ex.getMessage().contains("No authentication integration"));
        }

        @Test
        @DisplayName("UT-SVC-A-004: No plugin supports request throws exception")
        void testAuthenticate_NoSupportingPlugin() throws AuthenticationException {
            Mockito.when(bindingResolver.resolveCandidates(Mockito.any(), Mockito.any()))
                    .thenReturn(Collections.singletonList(testIntegration));
            stubPlugin(testIntegration, plugin);
            Mockito.when(plugin.supports(Mockito.any())).thenReturn(false);

            AuthenticationException ex = Assertions.assertThrows(AuthenticationException.class, () ->
                    service.authenticate(testRequest));

            Assertions.assertTrue(ex.getMessage().contains("No authentication integration supports"));
        }

        @Test
        @DisplayName("UT-SVC-A-005: Plugin authentication failure")
        void testAuthenticate_PluginFailure() throws AuthenticationException {
            AuthenticationResult failureResult = AuthenticationResult.failure("Invalid credentials");

            Mockito.when(bindingResolver.resolveCandidates(Mockito.any(), Mockito.any()))
                    .thenReturn(Collections.singletonList(testIntegration));
            stubPlugin(testIntegration, plugin);
            Mockito.when(plugin.supports(Mockito.any())).thenReturn(true);
            Mockito.when(plugin.authenticate(Mockito.any(), Mockito.eq(testIntegration))).thenReturn(failureResult);

            AuthenticationOutcome outcome = service.authenticateWithOutcome(testRequest);

            Assertions.assertNotNull(outcome);
            Assertions.assertFalse(outcome.getAuthResult().isSuccess());
        }

        @Test
        @DisplayName("UT-SVC-A-006: Multiple candidates, first supporting plugin is used")
        void testAuthenticate_MultipleCandidatesFirstSupports() throws AuthenticationException {
            AuthenticationIntegration integration2 = AuthenticationIntegration.builder()
                    .name("integration2")
                    .type("ldap")
                    .properties(new HashMap<>())
                    .build();

            AuthenticationPlugin plugin2 = Mockito.mock(AuthenticationPlugin.class);

            BasicPrincipal principal = BasicPrincipal.builder()
                    .name("alice")
                    .authenticator("test_integration")
                    .build();

            Mockito.when(bindingResolver.resolveCandidates(Mockito.any(), Mockito.any()))
                    .thenReturn(Arrays.asList(testIntegration, integration2));
            stubPlugin(testIntegration, plugin);
            stubPlugin(integration2, plugin2);
            Mockito.when(plugin.supports(Mockito.any())).thenReturn(true);
            Mockito.when(plugin.authenticate(Mockito.any(), Mockito.any())).thenReturn(AuthenticationResult.success(principal));

            service.authenticate(testRequest);

            Mockito.verify(plugin).authenticate(Mockito.any(), Mockito.eq(testIntegration));
            Mockito.verify(plugin2, Mockito.never()).authenticate(Mockito.any(), Mockito.any());
        }

        @Test
        @DisplayName("UT-SVC-A-007: Multiple candidates, continue-worthy failure falls through to next")
        void testAuthenticate_MultipleCandidatesContinueFailureFallsThrough() throws AuthenticationException {
            AuthenticationIntegration integration2 = AuthenticationIntegration.builder()
                    .name("integration2")
                    .type("ldap")
                    .properties(new HashMap<>())
                    .build();

            AuthenticationPlugin plugin2 = Mockito.mock(AuthenticationPlugin.class);

            AuthenticationResult failureResult = AuthenticationResult.failure(
                    AuthenticationFailureType.USER_NOT_FOUND,
                    "User not found"
            );
            AuthenticationResult successResult = AuthenticationResult.success(
                    BasicPrincipal.builder()
                            .name("alice")
                            .authenticator("integration2")
                            .build()
            );

            Mockito.when(bindingResolver.resolveCandidates(Mockito.any(), Mockito.any()))
                    .thenReturn(Arrays.asList(testIntegration, integration2));
            Mockito.when(bindingResolver.hasUserBinding(Mockito.anyString()))
                    .thenReturn(false);
            stubPlugin(testIntegration, plugin);
            stubPlugin(integration2, plugin2);
            Mockito.when(plugin.supports(Mockito.any())).thenReturn(true);
            Mockito.when(plugin.authenticate(Mockito.any(), Mockito.eq(testIntegration))).thenReturn(failureResult);
            Mockito.when(plugin2.supports(Mockito.any())).thenReturn(true);
            Mockito.when(plugin2.authenticate(Mockito.any(), Mockito.eq(integration2))).thenReturn(successResult);

            AuthenticationResult result = service.authenticate(testRequest);

            Assertions.assertTrue(result.isSuccess());
            Mockito.verify(plugin).authenticate(Mockito.any(), Mockito.eq(testIntegration));
            Mockito.verify(plugin2).authenticate(Mockito.any(), Mockito.eq(integration2));
        }

        @Test
        @DisplayName("UT-SVC-A-008: No-binding chain continues when candidate throws exception")
        void testAuthenticate_NoBindingChainContinuesAfterException() throws AuthenticationException {
            AuthenticationIntegration integration2 = AuthenticationIntegration.builder()
                    .name("integration2")
                    .type("ldap")
                    .properties(new HashMap<>())
                    .build();
            AuthenticationPlugin plugin2 = Mockito.mock(AuthenticationPlugin.class);

            AuthenticationResult successResult = AuthenticationResult.success(
                    BasicPrincipal.builder()
                            .name("alice")
                            .authenticator("integration2")
                            .build()
            );

            Mockito.when(bindingResolver.resolveCandidates(Mockito.any(), Mockito.any()))
                    .thenReturn(Arrays.asList(testIntegration, integration2));
            Mockito.when(bindingResolver.hasUserBinding(Mockito.anyString()))
                    .thenReturn(false);
            stubPlugin(testIntegration, plugin);
            stubPlugin(integration2, plugin2);
            Mockito.when(plugin.supports(Mockito.any())).thenReturn(true);
            Mockito.when(plugin.authenticate(Mockito.any(), Mockito.eq(testIntegration)))
                    .thenThrow(new AuthenticationException(
                            "integration unavailable",
                            AuthenticationFailureType.SOURCE_UNAVAILABLE
                    ));
            Mockito.when(plugin2.supports(Mockito.any())).thenReturn(true);
            Mockito.when(plugin2.authenticate(Mockito.any(), Mockito.eq(integration2))).thenReturn(successResult);

            AuthenticationResult result = service.authenticate(testRequest);

            Assertions.assertTrue(result.isSuccess());
            Mockito.verify(plugin).authenticate(Mockito.any(), Mockito.eq(testIntegration));
            Mockito.verify(plugin2).authenticate(Mockito.any(), Mockito.eq(integration2));
        }

        @Test
        @DisplayName("UT-SVC-A-011: No-binding chain stops on non-continue failure result")
        void testAuthenticate_NoBindingChainStopsOnBadCredentialFailure() throws AuthenticationException {
            AuthenticationIntegration integration2 = AuthenticationIntegration.builder()
                    .name("integration2")
                    .type("ldap")
                    .properties(new HashMap<>())
                    .build();
            AuthenticationPlugin plugin2 = Mockito.mock(AuthenticationPlugin.class);

            AuthenticationResult failureResult = AuthenticationResult.failure(
                    AuthenticationFailureType.BAD_CREDENTIAL,
                    "Bad password"
            );

            Mockito.when(bindingResolver.resolveCandidates(Mockito.any(), Mockito.any()))
                    .thenReturn(Arrays.asList(testIntegration, integration2));
            Mockito.when(bindingResolver.hasUserBinding(Mockito.anyString()))
                    .thenReturn(false);
            stubPlugin(testIntegration, plugin);
            stubPlugin(integration2, plugin2);
            Mockito.when(plugin.supports(Mockito.any())).thenReturn(true);
            Mockito.when(plugin.authenticate(Mockito.any(), Mockito.eq(testIntegration))).thenReturn(failureResult);

            AuthenticationResult result = service.authenticate(testRequest);

            Assertions.assertTrue(result.isFailure());
            Assertions.assertEquals(AuthenticationFailureType.BAD_CREDENTIAL, result.getException().getFailureType());
            Mockito.verify(plugin).authenticate(Mockito.any(), Mockito.eq(testIntegration));
            Mockito.verify(plugin2, Mockito.never()).authenticate(Mockito.any(), Mockito.any());
        }

        @Test
        @DisplayName("UT-SVC-A-012: No-binding chain stops on fatal plugin exception")
        void testAuthenticate_NoBindingChainStopsOnMisconfiguredException() throws AuthenticationException {
            AuthenticationIntegration integration2 = AuthenticationIntegration.builder()
                    .name("integration2")
                    .type("ldap")
                    .properties(new HashMap<>())
                    .build();
            AuthenticationPlugin plugin2 = Mockito.mock(AuthenticationPlugin.class);

            Mockito.when(bindingResolver.resolveCandidates(Mockito.any(), Mockito.any()))
                    .thenReturn(Arrays.asList(testIntegration, integration2));
            Mockito.when(bindingResolver.hasUserBinding(Mockito.anyString()))
                    .thenReturn(false);
            stubPlugin(testIntegration, plugin);
            stubPlugin(integration2, plugin2);
            Mockito.when(plugin.supports(Mockito.any())).thenReturn(true);
            Mockito.when(plugin.authenticate(Mockito.any(), Mockito.eq(testIntegration)))
                    .thenThrow(new AuthenticationException(
                            "integration misconfigured",
                            AuthenticationFailureType.MISCONFIGURED
                    ));

            AuthenticationException ex = Assertions.assertThrows(AuthenticationException.class, () ->
                    service.authenticate(testRequest));

            Assertions.assertEquals(AuthenticationFailureType.MISCONFIGURED, ex.getFailureType());
            Mockito.verify(plugin).authenticate(Mockito.any(), Mockito.eq(testIntegration));
            Mockito.verify(plugin2, Mockito.never()).authenticate(Mockito.any(), Mockito.any());
        }

        @Test
        @DisplayName("UT-SVC-A-009: User binding is fail-fast and does not fallback on failure result")
        void testAuthenticate_UserBindingFailFastOnFailureResult() throws AuthenticationException {
            AuthenticationIntegration integration2 = AuthenticationIntegration.builder()
                    .name("integration2")
                    .type("ldap")
                    .properties(new HashMap<>())
                    .build();
            AuthenticationPlugin plugin2 = Mockito.mock(AuthenticationPlugin.class);
            AuthenticationResult failureResult = AuthenticationResult.failure("Invalid credentials");

            Mockito.when(bindingResolver.resolveCandidates(Mockito.any(), Mockito.any()))
                    .thenReturn(Arrays.asList(testIntegration, integration2));
            Mockito.when(bindingResolver.hasUserBinding(Mockito.anyString()))
                    .thenReturn(true);
            stubPlugin(testIntegration, plugin);
            stubPlugin(integration2, plugin2);
            Mockito.when(plugin.supports(Mockito.any())).thenReturn(true);
            Mockito.when(plugin.authenticate(Mockito.any(), Mockito.eq(testIntegration))).thenReturn(failureResult);

            AuthenticationResult result = service.authenticate(testRequest);

            Assertions.assertTrue(result.isFailure());
            Mockito.verify(plugin).authenticate(Mockito.any(), Mockito.eq(testIntegration));
            Mockito.verify(plugin2, Mockito.never()).authenticate(Mockito.any(), Mockito.any());
        }

        @Test
        @DisplayName("UT-SVC-A-010: User binding is fail-fast and propagates plugin exception")
        void testAuthenticate_UserBindingFailFastOnPluginException() throws AuthenticationException {
            AuthenticationIntegration integration2 = AuthenticationIntegration.builder()
                    .name("integration2")
                    .type("ldap")
                    .properties(new HashMap<>())
                    .build();
            AuthenticationPlugin plugin2 = Mockito.mock(AuthenticationPlugin.class);

            Mockito.when(bindingResolver.resolveCandidates(Mockito.any(), Mockito.any()))
                    .thenReturn(Arrays.asList(testIntegration, integration2));
            Mockito.when(bindingResolver.hasUserBinding(Mockito.anyString()))
                    .thenReturn(true);
            stubPlugin(testIntegration, plugin);
            stubPlugin(integration2, plugin2);
            Mockito.when(plugin.supports(Mockito.any())).thenReturn(true);
            Mockito.when(plugin.authenticate(Mockito.any(), Mockito.eq(testIntegration)))
                    .thenThrow(new AuthenticationException("bound integration internal error"));

            AuthenticationException ex = Assertions.assertThrows(AuthenticationException.class, () ->
                    service.authenticate(testRequest));

            Assertions.assertTrue(ex.getMessage().contains("bound integration internal error"));
            Mockito.verify(plugin).authenticate(Mockito.any(), Mockito.eq(testIntegration));
            Mockito.verify(plugin2, Mockito.never()).authenticate(Mockito.any(), Mockito.any());
        }
    }

    // ==================== Authentication Outcome Tests ====================

    @Nested
    @DisplayName("Authentication Outcome Tests")
    class AuthenticationOutcomeTests {

        @BeforeEach
        void setUp() {
            service = new AuthenticationService(
                    integrationRegistry, pluginManager, bindingResolver);
        }

        @Test
        @DisplayName("UT-SVC-O-001: Outcome includes all components on success")
        void testAuthenticateWithOutcome_Success() throws AuthenticationException {
            BasicPrincipal principal = BasicPrincipal.builder()
                    .name("alice")
                    .authenticator("test_integration")
                    .build();

            AuthenticationResult successResult = AuthenticationResult.success(principal);

            Mockito.when(bindingResolver.resolveCandidates(Mockito.any(), Mockito.any()))
                    .thenReturn(Collections.singletonList(testIntegration));
            stubPlugin(testIntegration, plugin);
            Mockito.when(plugin.supports(Mockito.any())).thenReturn(true);
            Mockito.when(plugin.authenticate(Mockito.any(), Mockito.eq(testIntegration))).thenReturn(successResult);
            AuthenticationOutcome outcome = service.authenticateWithOutcome(testRequest);

            Assertions.assertNotNull(outcome);
            Assertions.assertTrue(outcome.getAuthResult().isSuccess());
            Assertions.assertEquals(testIntegration, outcome.getIntegration());
            Mockito.verify(plugin).authenticate(Mockito.any(), Mockito.eq(testIntegration));
        }

        @Test
        @DisplayName("UT-SVC-O-001A: Outcome includes granted roles on success")
        void testAuthenticateWithOutcome_SuccessIncludesGrantedRoles() throws AuthenticationException {
            service = new AuthenticationService(
                    integrationRegistry, pluginManager, bindingResolver, roleMappingEvaluator);

            BasicPrincipal principal = BasicPrincipal.builder()
                    .name("alice")
                    .authenticator("test_integration")
                    .build();

            AuthenticationResult successResult = AuthenticationResult.success(principal);

            Mockito.when(bindingResolver.resolveCandidates(Mockito.any(), Mockito.any()))
                    .thenReturn(Collections.singletonList(testIntegration));
            stubPlugin(testIntegration, plugin);
            Mockito.when(plugin.supports(Mockito.any())).thenReturn(true);
            Mockito.when(plugin.authenticate(Mockito.any(), Mockito.eq(testIntegration))).thenReturn(successResult);
            Mockito.when(roleMappingEvaluator.evaluate(testIntegration, principal)).thenReturn(Set.of("admin"));

            AuthenticationOutcome outcome = service.authenticateWithOutcome(testRequest);

            Assertions.assertEquals(Set.of("admin"), outcome.getGrantedRoles());
            Assertions.assertEquals(Set.of("admin"), outcome.getAuthResult().getGrantedRoles());
        }

        @Test
        @DisplayName("UT-SVC-O-001B: Continue outcome keeps empty granted roles")
        void testAuthenticateWithOutcome_ContinueHasEmptyGrantedRoles() throws AuthenticationException {
            byte[] challengeData = "challenge".getBytes(StandardCharsets.UTF_8);
            AuthenticationResult continueResult = AuthenticationResult.continueWith("state", challengeData);

            Mockito.when(bindingResolver.resolveCandidates(Mockito.any(), Mockito.any()))
                    .thenReturn(Collections.singletonList(testIntegration));
            stubPlugin(testIntegration, plugin);
            Mockito.when(plugin.supports(Mockito.any())).thenReturn(true);
            Mockito.when(plugin.authenticate(Mockito.any(), Mockito.eq(testIntegration))).thenReturn(continueResult);

            AuthenticationOutcome outcome = service.authenticateWithOutcome(testRequest);

            Assertions.assertTrue(outcome.isContinue());
            Assertions.assertTrue(outcome.getGrantedRoles().isEmpty());
            Mockito.verify(roleMappingEvaluator, Mockito.never()).evaluate(Mockito.any(), Mockito.any());
        }

        @Test
        @DisplayName("UT-SVC-O-002: Outcome on failure does not resolve user or roles")
        void testAuthenticateWithOutcome_FailureShortCircuits() throws AuthenticationException {
            AuthenticationResult failureResult = AuthenticationResult.failure("Bad password");

            Mockito.when(bindingResolver.resolveCandidates(Mockito.any(), Mockito.any()))
                    .thenReturn(Collections.singletonList(testIntegration));
            stubPlugin(testIntegration, plugin);
            Mockito.when(plugin.supports(Mockito.any())).thenReturn(true);
            Mockito.when(plugin.authenticate(Mockito.any(), Mockito.eq(testIntegration))).thenReturn(failureResult);

            AuthenticationOutcome outcome = service.authenticateWithOutcome(testRequest);

            Assertions.assertFalse(outcome.getAuthResult().isSuccess());
        }
    }

    // ==================== Component Integration Tests ====================

    @Nested
    @DisplayName("Component Integration Tests")
    class ComponentIntegrationTests {

        @Test
        @DisplayName("UT-SVC-I-001: Service works with minimal dependencies (defaults)")
        void testServiceWithMinimalDeps() throws AuthenticationException {
            service = new AuthenticationService(integrationRegistry, pluginManager, bindingResolver);

            BasicPrincipal principal = BasicPrincipal.builder()
                    .name("alice")
                    .authenticator("test_integration")
                    .build();

            Mockito.when(bindingResolver.resolveCandidates(Mockito.any(), Mockito.any()))
                    .thenReturn(Collections.singletonList(testIntegration));
            stubPlugin(testIntegration, plugin);
            Mockito.when(plugin.supports(Mockito.any())).thenReturn(true);
            Mockito.when(plugin.authenticate(Mockito.any(), Mockito.any())).thenReturn(AuthenticationResult.success(principal));

            AuthenticationResult result = service.authenticate(testRequest);

            Assertions.assertNotNull(result);
            Assertions.assertTrue(result.isSuccess());
        }

        @Test
        @DisplayName("UT-SVC-I-002: Service handles authentication result properly")
        void testServiceWithValidResult() throws AuthenticationException {
            service = new AuthenticationService(
                    integrationRegistry, pluginManager, bindingResolver);

            BasicPrincipal principal = BasicPrincipal.builder()
                    .name("alice")
                    .authenticator("test_integration")
                    .build();

            AuthenticationResult successResult = AuthenticationResult.success(principal);

            Mockito.when(bindingResolver.resolveCandidates(Mockito.any(), Mockito.any()))
                    .thenReturn(Collections.singletonList(testIntegration));
            stubPlugin(testIntegration, plugin);
            Mockito.when(plugin.supports(Mockito.any())).thenReturn(true);
            Mockito.when(plugin.authenticate(Mockito.any(), Mockito.any())).thenReturn(successResult);

            AuthenticationOutcome outcome = service.authenticateWithOutcome(testRequest);

            Assertions.assertNotNull(outcome);
            Assertions.assertTrue(outcome.getAuthResult().isSuccess());
        }
    }

    // ==================== External Plugin Management Tests ====================

    @Nested
    @DisplayName("External Plugin Management Tests")
    class ExternalPluginManagementTests {

        @BeforeEach
        void setUp() {
            service = new AuthenticationService(integrationRegistry, pluginManager, bindingResolver);
        }

        @Test
        @DisplayName("UT-SVC-EPM-001: Load external plugins delegates to plugin manager")
        void testLoadExternalPlugins() throws AuthenticationException {
            // Given
            ClassLoader parent = Thread.currentThread().getContextClassLoader();

            // When
            service.loadExternalPlugins(Arrays.asList(Path.of("/tmp/plugins")), parent);

            // Then
            Mockito.verify(pluginManager).loadAll(Arrays.asList(Path.of("/tmp/plugins")), parent);
        }
    }

    // ==================== Getter Tests ====================

    @Nested
    @DisplayName("Getter Tests")
    class GetterTests {

        @BeforeEach
        void setUp() {
            service = new AuthenticationService(integrationRegistry, pluginManager, bindingResolver);
        }

        @Test
        @DisplayName("UT-SVC-G-001: Get integration registry")
        void testGetIntegrationRegistry() {
            Assertions.assertEquals(integrationRegistry, service.getIntegrationRegistry());
        }

        @Test
        @DisplayName("UT-SVC-G-002: Get plugin manager")
        void testGetPluginManager() {
            Assertions.assertEquals(pluginManager, service.getPluginManager());
        }

        @Test
        @DisplayName("UT-SVC-G-003: Get binding resolver")
        void testGetBindingResolver() {
            Assertions.assertEquals(bindingResolver, service.getBindingResolver());
        }
    }

    @Test
    @DisplayName("UT-SVC-D-001: Direct success path evaluates granted roles")
    void testDirectSuccessEvaluatesGrantedRoles() throws AuthenticationException {
        service = new AuthenticationService(
                integrationRegistry, pluginManager, bindingResolver, roleMappingEvaluator);

        BasicPrincipal principal = BasicPrincipal.builder()
                .name("alice")
                .authenticator("test_integration")
                .build();

        AuthenticationResult successResult = AuthenticationResult.success(principal);

        Mockito.when(bindingResolver.resolveCandidates(Mockito.eq("alice"), Mockito.any()))
                .thenReturn(Collections.singletonList(testIntegration));
        Mockito.when(bindingResolver.hasUserBinding(Mockito.eq("alice"))).thenReturn(false);
        stubPlugin(testIntegration, plugin);
        Mockito.when(plugin.supports(Mockito.any())).thenReturn(true);
        Mockito.when(plugin.authenticate(Mockito.any(), Mockito.eq(testIntegration))).thenReturn(successResult);
        Mockito.when(roleMappingEvaluator.evaluate(testIntegration, principal)).thenReturn(Set.of("admin", "analyst"));

        AuthenticationResult result = service.authenticate(testRequest);

        Assertions.assertTrue(result.isSuccess());
        Assertions.assertEquals(Set.of("admin", "analyst"), result.getGrantedRoles());
        Mockito.verify(roleMappingEvaluator).evaluate(testIntegration, principal);
    }

    @Test
    @DisplayName("UT-SVC-D-002: Direct continue path skips role mapping")
    void testDirectContinueSkipsRoleMapping() throws AuthenticationException {
        service = new AuthenticationService(
                integrationRegistry, pluginManager, bindingResolver, roleMappingEvaluator);

        AuthenticationResult continueResult = AuthenticationResult.continueWith(
                "state", "challenge".getBytes(StandardCharsets.UTF_8));

        Mockito.when(bindingResolver.resolveCandidates(Mockito.eq("alice"), Mockito.any()))
                .thenReturn(Collections.singletonList(testIntegration));
        Mockito.when(bindingResolver.hasUserBinding(Mockito.eq("alice"))).thenReturn(false);
        stubPlugin(testIntegration, plugin);
        Mockito.when(plugin.supports(Mockito.any())).thenReturn(true);
        Mockito.when(plugin.authenticate(Mockito.any(), Mockito.eq(testIntegration))).thenReturn(continueResult);

        AuthenticationOutcome outcome = service.authenticateWithOutcome(testRequest);

        Assertions.assertTrue(outcome.isContinue());
        Assertions.assertTrue(outcome.getGrantedRoles().isEmpty());
        Mockito.verify(roleMappingEvaluator, Mockito.never()).evaluate(Mockito.any(), Mockito.any());
    }

    @Test
    @DisplayName("UT-SVC-D-003: Default evaluator ignores inline role mapping rules")
    void testDirectDefaultEvaluatorIgnoresInlineRoleMappingRules() throws AuthenticationException {
        service = new AuthenticationService(integrationRegistry, pluginManager, bindingResolver);

        HashMap<String, String> properties = new HashMap<>();
        properties.put("role_mapping.rule.oncall.condition", "has_group(\"oncall\") && has_scope(\"logs:write\")");
        properties.put("role_mapping.rule.oncall.roles", "logs_reader");
        AuthenticationIntegration integration = AuthenticationIntegration.builder()
                .name("test_integration")
                .type("oidc")
                .properties(properties)
                .build();

        BasicPrincipal principal = BasicPrincipal.builder()
                .name("alice")
                .authenticator("test_integration")
                .externalGroups(Set.of("oncall"))
                .multiValueAttributes(Collections.singletonMap("scope", Set.of("logs:write")))
                .build();

        AuthenticationResult successResult = AuthenticationResult.success(principal);

        Mockito.when(bindingResolver.resolveCandidates(Mockito.eq("alice"), Mockito.any()))
                .thenReturn(Collections.singletonList(integration));
        Mockito.when(bindingResolver.hasUserBinding(Mockito.eq("alice"))).thenReturn(false);
        stubPlugin(integration, plugin);
        Mockito.when(plugin.supports(Mockito.any())).thenReturn(true);
        Mockito.when(plugin.authenticate(Mockito.any(), Mockito.eq(integration))).thenReturn(successResult);

        AuthenticationResult result = service.authenticate(testRequest);

        Assertions.assertTrue(result.isSuccess());
        Assertions.assertEquals(Collections.emptySet(), result.getGrantedRoles());
    }

    @Test
    @DisplayName("UT-SVC-D-004: Config replacement defers closure submission until active lease releases")
    void testConcurrentConfigReplacementKeepsActiveAuthenticationPluginOpen() throws Exception {
        assertConfigReplacementDefersClosureSubmission(false);
        assertConfigReplacementDefersClosureSubmission(true);
    }

    private void assertConfigReplacementDefersClosureSubmission(boolean bindUser) throws Exception {
        IntegrationRegistry realRegistry = new IntegrationRegistry();
        BindingRegistry realBindings = new BindingRegistry();
        ExecutorService closureWorker = Executors.newSingleThreadExecutor();
        AtomicInteger submittedClosures = new AtomicInteger(0);
        Executor countingExecutor = command -> {
            submittedClosures.incrementAndGet();
            closureWorker.execute(command);
        };
        AuthenticationPluginManager realManager = new AuthenticationPluginManager(
                new DirectoryPluginRuntimeManager<>(), ClassLoadingPolicy.defaultPolicy(), countingExecutor, 4);
        List<String> closedMarkers = new CopyOnWriteArrayList<>();
        CountDownLatch v1AuthEntered = new CountDownLatch(1);
        CountDownLatch releaseV1Auth = new CountDownLatch(1);
        AtomicBoolean closedDuringAuth = new AtomicBoolean(false);
        realManager.registerFactory(new AuthenticationPluginFactory() {
            @Override
            public String name() {
                return "blocking-service-test";
            }

            @Override
            public AuthenticationPlugin create() {
                return new BlockingServicePlugin(
                        closedMarkers, null, null, v1AuthEntered, releaseV1Auth, closedDuringAuth, null);
            }
        });

        AuthenticationIntegration v1 = AuthenticationIntegration.builder()
                .name("corp")
                .type("blocking-service-test")
                .property("marker", "v1")
                .build();
        AuthenticationIntegration v2 = AuthenticationIntegration.builder()
                .name("corp")
                .type("blocking-service-test")
                .property("marker", "v2")
                .build();
        realRegistry.register(v1);
        realRegistry.setAuthenticationChain(Collections.singletonList(v1));
        if (bindUser) {
            realBindings.register("alice", "corp");
        }

        AuthenticationService realService = new AuthenticationService(
                realRegistry, realManager, new BindingResolver(realRegistry, realBindings), roleMappingEvaluator);

        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<AuthenticationOutcome> activeFuture = executor.submit(
                    () -> realService.authenticateWithOutcome(testRequest));
            Assertions.assertTrue(v1AuthEntered.await(5, TimeUnit.SECONDS),
                    "Timed out waiting for v1 authenticate() to enter");

            realRegistry.register(v2);
            realRegistry.setAuthenticationChain(Collections.singletonList(v2));

            AuthenticationOutcome secondOutcome = realService.authenticateWithOutcome(testRequest);
            Assertions.assertTrue(secondOutcome.isSuccess());
            Assertions.assertEquals("v2", secondOutcome.getAuthResult().getPrincipal().getAuthenticator());
            Assertions.assertEquals(0, submittedClosures.get(),
                    "Closure task must not be submitted while an active lease holds v1");
            Assertions.assertTrue(closedMarkers.isEmpty());

            releaseV1Auth.countDown();
            AuthenticationOutcome firstOutcome = activeFuture.get(5, TimeUnit.SECONDS);
            Assertions.assertTrue(firstOutcome.isSuccess());
            Assertions.assertEquals("v1", firstOutcome.getAuthResult().getPrincipal().getAuthenticator());
            Assertions.assertFalse(closedDuringAuth.get());

            Assertions.assertTrue(realManager.awaitPendingClosures(5, TimeUnit.SECONDS));
            Assertions.assertEquals(1, submittedClosures.get());
            Assertions.assertEquals(Collections.singletonList("v1"), closedMarkers);
        } finally {
            releaseV1Auth.countDown();
            executor.shutdownNow();
            closureWorker.shutdownNow();
        }
    }

    @Test
    @DisplayName("UT-SVC-D-005: Superseded standalone request cannot overwrite newer plugin instance")
    void testSupersededStandaloneRequestDoesNotOverwriteNewerPlugin() throws Exception {
        IntegrationRegistry realRegistry = new IntegrationRegistry();
        BindingRegistry realBindings = new BindingRegistry();
        AuthenticationPluginManager realManager = new AuthenticationPluginManager();
        List<String> closedMarkers = new CopyOnWriteArrayList<>();
        List<BlockingServicePlugin> createdPlugins = new CopyOnWriteArrayList<>();
        CountDownLatch v1InitEntered = new CountDownLatch(1);
        CountDownLatch releaseV1Init = new CountDownLatch(1);
        realManager.registerFactory(new AuthenticationPluginFactory() {
            @Override
            public String name() {
                return "blocking-service-test";
            }

            @Override
            public AuthenticationPlugin create() {
                return new BlockingServicePlugin(
                        closedMarkers, v1InitEntered, releaseV1Init, null, null, null, createdPlugins);
            }
        });

        AuthenticationIntegration v1 = AuthenticationIntegration.builder()
                .name("corp")
                .type("blocking-service-test")
                .property("marker", "v1")
                .build();
        AuthenticationIntegration v2 = AuthenticationIntegration.builder()
                .name("corp")
                .type("blocking-service-test")
                .property("marker", "v2")
                .build();
        realRegistry.register(v1);
        realRegistry.setAuthenticationChain(Collections.singletonList(v1));

        AuthenticationService realService = new AuthenticationService(
                realRegistry, realManager, new BindingResolver(realRegistry, realBindings), roleMappingEvaluator);

        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<AuthenticationOutcome> staleFuture = executor.submit(
                    () -> realService.authenticateWithOutcome(testRequest));
            Assertions.assertTrue(v1InitEntered.await(5, TimeUnit.SECONDS),
                    "Timed out waiting for v1 initialize() to enter");

            realRegistry.register(v2);
            realRegistry.setAuthenticationChain(Collections.singletonList(v2));

            AuthenticationOutcome currentOutcome = realService.authenticateWithOutcome(testRequest);
            Assertions.assertTrue(currentOutcome.isSuccess());
            Assertions.assertEquals("v2", currentOutcome.getAuthResult().getPrincipal().getAuthenticator());
            Assertions.assertEquals(2, createdPlugins.size());
            BlockingServicePlugin v2Plugin = createdPlugins.get(1);
            Assertions.assertEquals(1, v2Plugin.getAuthCount());

            releaseV1Init.countDown();
            AuthenticationOutcome retriedOutcome = staleFuture.get(5, TimeUnit.SECONDS);
            Assertions.assertTrue(retriedOutcome.isSuccess());
            Assertions.assertEquals("v2", retriedOutcome.getAuthResult().getPrincipal().getAuthenticator());

            Assertions.assertTrue(realManager.awaitPendingClosures(5, TimeUnit.SECONDS));
            Assertions.assertEquals(Collections.singletonList("v1"), closedMarkers);
            Assertions.assertEquals(2, createdPlugins.size());
            Assertions.assertEquals(2, v2Plugin.getAuthCount());
        } finally {
            releaseV1Init.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    @DisplayName("UT-SVC-D-006: Direct, chain, and default entries with same name keep independent configs")
    void testSameNameScopeIsolationAcrossDirectChainAndDefault() throws Exception {
        IntegrationRegistry realRegistry = new IntegrationRegistry();
        BindingRegistry realBindings = new BindingRegistry();
        AuthenticationPluginManager realManager = new AuthenticationPluginManager();
        List<String> closedMarkers = new CopyOnWriteArrayList<>();
        List<BlockingServicePlugin> createdPlugins = new CopyOnWriteArrayList<>();
        realManager.registerFactory(new AuthenticationPluginFactory() {
            @Override
            public String name() {
                return "scoped-service-test";
            }

            @Override
            public AuthenticationPlugin create() {
                return new BlockingServicePlugin(closedMarkers, null, null, null, null, null, createdPlugins);
            }
        });

        AuthenticationIntegration directCfg = AuthenticationIntegration.builder()
                .name("shared").type("scoped-service-test").property("marker", "direct").build();
        AuthenticationIntegration chainCfg = AuthenticationIntegration.builder()
                .name("shared").type("scoped-service-test").property("marker", "chain").build();
        AuthenticationIntegration defaultCfg = AuthenticationIntegration.builder()
                .name("shared").type("scoped-service-test").property("marker", "default").build();

        realRegistry.register(directCfg);
        realRegistry.setAuthenticationChain(Collections.singletonList(chainCfg));
        realRegistry.setDefaultPasswordIntegration(defaultCfg);
        realBindings.register("bound_user", "shared");

        AuthenticationService realService = new AuthenticationService(
                realRegistry, realManager, new BindingResolver(realRegistry, realBindings), roleMappingEvaluator);

        AuthenticationRequest boundRequest = AuthenticationRequest.builder()
                .username("bound_user")
                .credentialType(CredentialType.CLEAR_TEXT_PASSWORD)
                .credential("pw".getBytes(StandardCharsets.UTF_8))
                .build();
        AuthenticationRequest unboundRequest = AuthenticationRequest.builder()
                .username("unbound_user")
                .credentialType(CredentialType.CLEAR_TEXT_PASSWORD)
                .credential("pw".getBytes(StandardCharsets.UTF_8))
                .build();

        for (int i = 0; i < 2; i++) {
            AuthenticationOutcome chainOutcome = realService.authenticateWithOutcome(unboundRequest);
            Assertions.assertTrue(chainOutcome.isSuccess());
            Assertions.assertEquals("chain", chainOutcome.getAuthResult().getPrincipal().getAuthenticator());
            Assertions.assertEquals("chain", chainOutcome.getIntegration().getProperty("marker", "missing"));

            AuthenticationOutcome boundOutcome = realService.authenticateWithOutcome(boundRequest);
            Assertions.assertTrue(boundOutcome.isSuccess());
            Assertions.assertEquals("direct", boundOutcome.getAuthResult().getPrincipal().getAuthenticator());
            Assertions.assertEquals("direct", boundOutcome.getIntegration().getProperty("marker", "missing"));
        }

        Assertions.assertEquals(2, createdPlugins.size());
        Assertions.assertTrue(closedMarkers.isEmpty());
        Assertions.assertEquals(2, createdPlugins.get(0).getAuthCount());
        Assertions.assertEquals(2, createdPlugins.get(1).getAuthCount());

        // With an empty chain, unbound authentication falls back to the default entry instead of direct.
        realRegistry.setAuthenticationChain(Collections.emptyList());
        AuthenticationOutcome defaultOutcome = realService.authenticateWithOutcome(unboundRequest);
        Assertions.assertTrue(defaultOutcome.isSuccess());
        Assertions.assertEquals("default", defaultOutcome.getAuthResult().getPrincipal().getAuthenticator());
        Assertions.assertEquals("default", defaultOutcome.getIntegration().getProperty("marker", "missing"));
    }

    @Test
    @DisplayName("UT-SVC-D-007: Unbound chain skips removed candidate while missing direct binding fails")
    void testUnboundChainSkipsRemovedCandidateAndDirectBindingStillFails() throws Exception {
        IntegrationRegistry realRegistry = new IntegrationRegistry();
        BindingRegistry realBindings = new BindingRegistry();
        AuthenticationPluginManager realManager = new AuthenticationPluginManager();
        realManager.registerFactory(new AuthenticationPluginFactory() {
            @Override
            public String name() {
                return "chain-skip-test";
            }

            @Override
            public AuthenticationPlugin create() {
                return new BlockingServicePlugin(null, null, null, null, null, null, null);
            }
        });

        AuthenticationIntegration first = AuthenticationIntegration.builder()
                .name("first").type("chain-skip-test").property("marker", "first").build();
        AuthenticationIntegration second = AuthenticationIntegration.builder()
                .name("second").type("chain-skip-test").property("marker", "second").build();
        realRegistry.register(first);
        realRegistry.register(second);
        realRegistry.setAuthenticationChain(Arrays.asList(first, second));
        realBindings.register("bound_gone", "first");

        BindingResolver removingResolver = new BindingResolver(realRegistry, realBindings) {
            @Override
            public List<AuthenticationIntegration> resolveCandidates(String username, AuthenticationRequest request) {
                if ("unbound_user".equals(username)) {
                    realRegistry.unregister("first");
                    return Arrays.asList(first, second);
                }
                return Collections.singletonList(first);
            }

            @Override
            public boolean hasUserBinding(String username) {
                return "bound_gone".equals(username);
            }
        };

        AuthenticationService realService = new AuthenticationService(
                realRegistry, realManager, removingResolver, roleMappingEvaluator);

        AuthenticationRequest unboundRequest = AuthenticationRequest.builder()
                .username("unbound_user")
                .credentialType(CredentialType.CLEAR_TEXT_PASSWORD)
                .credential("pw".getBytes(StandardCharsets.UTF_8))
                .build();
        AuthenticationOutcome outcome = realService.authenticateWithOutcome(unboundRequest);
        Assertions.assertTrue(outcome.isSuccess());
        Assertions.assertEquals("second", outcome.getAuthResult().getPrincipal().getAuthenticator());

        AuthenticationRequest boundRequest = AuthenticationRequest.builder()
                .username("bound_gone")
                .credentialType(CredentialType.CLEAR_TEXT_PASSWORD)
                .credential("pw".getBytes(StandardCharsets.UTF_8))
                .build();
        AuthenticationException ex = Assertions.assertThrows(AuthenticationException.class,
                () -> realService.authenticateWithOutcome(boundRequest));
        Assertions.assertEquals(AuthenticationFailureType.MISCONFIGURED, ex.getFailureType());
    }

    private void stubPlugin(AuthenticationIntegration integration, AuthenticationPlugin targetPlugin)
            throws AuthenticationException {
        Object revisionToken = new Object();
        Mockito.when(integrationRegistry.resolveCurrent(
                        Mockito.eq(integration.getName()), Mockito.any(IntegrationRegistry.CandidateScope.class)))
                .thenReturn(new IntegrationRegistry.VersionedIntegration(integration, revisionToken));
        Mockito.when(integrationRegistry.isCurrentRevision(
                        Mockito.eq(integration.getName()),
                        Mockito.any(IntegrationRegistry.CandidateScope.class),
                        Mockito.eq(revisionToken)))
                .thenReturn(true);
        Mockito.when(pluginManager.acquireOrCreatePluginLease(
                        Mockito.any(),
                        Mockito.eq(integration),
                        Mockito.eq(revisionToken),
                        Mockito.any()))
                .thenAnswer(invocation -> AuthenticationPluginManager.PluginLease.unmanagedForTest(targetPlugin));
    }

    private static final class BlockingServicePlugin implements AuthenticationPlugin {
        private final List<String> closedMarkers;
        private final CountDownLatch v1InitEntered;
        private final CountDownLatch releaseV1Init;
        private final CountDownLatch v1AuthEntered;
        private final CountDownLatch releaseV1Auth;
        private final AtomicBoolean closedDuringAuth;
        private final List<BlockingServicePlugin> createdPlugins;
        private final AtomicBoolean closed = new AtomicBoolean(false);
        private final AtomicInteger authCount = new AtomicInteger(0);
        private String marker;

        private BlockingServicePlugin(List<String> closedMarkers,
                CountDownLatch v1InitEntered, CountDownLatch releaseV1Init,
                CountDownLatch v1AuthEntered, CountDownLatch releaseV1Auth,
                AtomicBoolean closedDuringAuth, List<BlockingServicePlugin> createdPlugins) {
            this.closedMarkers = closedMarkers;
            this.v1InitEntered = v1InitEntered;
            this.releaseV1Init = releaseV1Init;
            this.v1AuthEntered = v1AuthEntered;
            this.releaseV1Auth = releaseV1Auth;
            this.closedDuringAuth = closedDuringAuth;
            this.createdPlugins = createdPlugins;
        }

        @Override
        public void initialize(AuthenticationIntegration integration) {
            marker = integration.getProperty("marker", "missing");
            if (createdPlugins != null) {
                createdPlugins.add(this);
            }
            if ("v1".equals(marker) && v1InitEntered != null && releaseV1Init != null) {
                v1InitEntered.countDown();
                try {
                    if (!releaseV1Init.await(5, TimeUnit.SECONDS)) {
                        throw new AssertionError("Timed out waiting to release v1 initialize()");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError("Interrupted during v1 initialize()", e);
                }
            }
        }

        @Override
        public String name() {
            return "blocking-service-test";
        }

        @Override
        public boolean supports(AuthenticationRequest request) {
            return true;
        }

        @Override
        public AuthenticationResult authenticate(
                AuthenticationRequest request, AuthenticationIntegration integration) {
            if ("v1".equals(marker) && v1AuthEntered != null && releaseV1Auth != null) {
                v1AuthEntered.countDown();
                try {
                    if (!releaseV1Auth.await(5, TimeUnit.SECONDS)) {
                        throw new AssertionError("Timed out waiting to release v1 authenticate()");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError("Interrupted during v1 authenticate()", e);
                }
                if (closed.get() && closedDuringAuth != null) {
                    closedDuringAuth.set(true);
                }
            }
            authCount.incrementAndGet();
            return AuthenticationResult.success(BasicPrincipal.builder()
                    .name(request.getUsername())
                    .authenticator(marker)
                    .build());
        }

        private int getAuthCount() {
            return authCount.get();
        }

        @Override
        public void close() {
            closed.set(true);
            if (marker != null) {
                closedMarkers.add(marker);
            }
        }
    }

}
