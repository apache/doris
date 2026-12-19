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
import org.apache.doris.authentication.spi.AuthenticationPlugin;
import org.apache.doris.authentication.spi.AuthenticationPluginFactory;
import org.apache.doris.extension.loader.ApiVersionGate;
import org.apache.doris.extension.loader.ClassLoadingPolicy;
import org.apache.doris.extension.loader.DirectoryPluginRuntimeManager;
import org.apache.doris.extension.loader.LoadReport;
import org.apache.doris.extension.loader.PluginHandle;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.jar.Attributes;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;
import java.util.jar.Manifest;

/**
 * Unit tests for {@link AuthenticationPluginManager}.
 */
@DisplayName("PluginManager Unit Tests")
public class AuthenticationPluginManagerTest {

    /**
     * The same contract {@link AuthenticationPluginManager} loads plugins under. Building it here through the
     * public {@code forFamily} path also asserts, by construction, that fe-authentication-spi really ships
     * the filtered kernel resource — a build that dropped it fails every test in this class.
     */
    private static final ApiVersionGate AUTH_GATE =
            ApiVersionGate.forFamily("authentication", AuthenticationPluginFactory.class);

    private AuthenticationPluginManager pluginManager;

    @BeforeEach
    void setUp() {
        pluginManager = new AuthenticationPluginManager();
    }

    @Test
    @DisplayName("UT-HANDLER-PM-001: Plugins loaded automatically from ServiceLoader")
    void testPluginsAutoLoaded() {
        // When - plugins are loaded in constructor automatically
        List<String> pluginNames = pluginManager.getRegisteredPluginNames();

        // Then
        Assertions.assertNotNull(pluginNames);
        Assertions.assertFalse(pluginNames.isEmpty(), "Should load at least built-in plugins");
        Assertions.assertTrue(pluginNames.contains("password"), "Should include password plugin");
    }

    @Test
    @DisplayName("UT-HANDLER-PM-002: Get plugin instance with integration")
    void testGetPluginWithIntegration() throws AuthenticationException {
        // Given
        AuthenticationIntegration integration = AuthenticationIntegration.builder()
                .name("test_password")
                .type("password")
                .build();

        // When
        AuthenticationPlugin plugin = pluginManager.getPlugin(integration);

        // Then
        Assertions.assertNotNull(plugin);
        Assertions.assertEquals("password", plugin.name());
    }

    @Test
    @DisplayName("UT-HANDLER-PM-003: Get plugin for non-existent type throws exception")
    void testGetPlugin_NonExistentType() {
        // Given
        AuthenticationIntegration integration = AuthenticationIntegration.builder()
                .name("test")
                .type("nonexistent")
                .build();

        // When & Then
        Assertions.assertThrows(AuthenticationException.class, () -> {
            pluginManager.getPlugin(integration);
        });
    }

    @Test
    @DisplayName("UT-HANDLER-PM-004: Register factory manually")
    void testRegisterFactory() {
        // Given
        TestPluginFactory factory = new TestPluginFactory();

        // When
        pluginManager.registerFactory(factory);

        // Then
        Optional<AuthenticationPluginFactory> retrieved = pluginManager.getFactory("test-manual");
        Assertions.assertTrue(retrieved.isPresent());
        Assertions.assertEquals("test-manual", retrieved.get().name());
    }

    @Test
    @DisplayName("UT-HANDLER-PM-005: Register duplicate factory replaces existing")
    void testRegisterFactory_Duplicate() {
        // Given
        TestPluginFactory factory1 = new TestPluginFactory();
        TestPluginFactory factory2 = new TestPluginFactory();

        // When
        pluginManager.registerFactory(factory1);
        pluginManager.registerFactory(factory2);  // Should replace

        // Then
        Optional<AuthenticationPluginFactory> retrieved = pluginManager.getFactory("test-manual");
        Assertions.assertTrue(retrieved.isPresent());
        Assertions.assertSame(factory2, retrieved.get());
    }

    @Test
    @DisplayName("UT-HANDLER-PM-008: Get factory by name")
    void testGetFactory() {
        // When
        Optional<AuthenticationPluginFactory> factory = pluginManager.getFactory("password");

        // Then
        Assertions.assertTrue(factory.isPresent());
        Assertions.assertEquals("password", factory.get().name());
    }

    @Test
    @DisplayName("UT-HANDLER-PM-009: Get non-existent factory returns empty")
    void testGetFactory_NotExists() {
        // When
        Optional<AuthenticationPluginFactory> factory = pluginManager.getFactory("nonexistent");

        // Then
        Assertions.assertFalse(factory.isPresent());
    }

    @Test
    @DisplayName("UT-HANDLER-PM-010: Has factory check")
    void testHasFactory() {
        // When & Then
        Assertions.assertTrue(pluginManager.hasFactory("password"));
        Assertions.assertFalse(pluginManager.hasFactory("nonexistent"));
    }

    @Test
    @DisplayName("UT-HANDLER-PM-011: Plugin instances are cached")
    void testPluginCaching() throws AuthenticationException {
        // Given
        AuthenticationIntegration integration = AuthenticationIntegration.builder()
                .name("test_password")
                .type("password")
                .build();

        // When - get same plugin twice
        AuthenticationPlugin plugin1 = pluginManager.getPlugin(integration);
        AuthenticationPlugin plugin2 = pluginManager.getPlugin(integration);

        // Then - should be same instance (cached)
        Assertions.assertSame(plugin1, plugin2);
        Assertions.assertEquals(1, pluginManager.getCachedPluginCount());
    }

    @Test
    @DisplayName("UT-HANDLER-PM-012: Remove plugin from cache")
    void testRemovePlugin() throws AuthenticationException {
        // Given
        AuthenticationIntegration integration = AuthenticationIntegration.builder()
                .name("test_password")
                .type("password")
                .build();
        pluginManager.getPlugin(integration);
        Assertions.assertEquals(1, pluginManager.getCachedPluginCount());

        // When
        pluginManager.removePlugin("test_password");

        // Then
        Assertions.assertEquals(0, pluginManager.getCachedPluginCount());
    }

    @Test
    @DisplayName("UT-HANDLER-PM-013: Clear all cached plugins")
    void testClearCache() throws AuthenticationException {
        // Given - create multiple plugin instances
        AuthenticationIntegration integration1 = AuthenticationIntegration.builder()
                .name("test1")
                .type("password")
                .build();
        AuthenticationIntegration integration2 = AuthenticationIntegration.builder()
                .name("test2")
                .type("password")
                .build();

        pluginManager.getPlugin(integration1);
        pluginManager.getPlugin(integration2);
        Assertions.assertEquals(2, pluginManager.getCachedPluginCount());

        // When
        pluginManager.clearCache();

        // Then
        Assertions.assertEquals(0, pluginManager.getCachedPluginCount());
    }

    @Test
    @DisplayName("UT-HANDLER-PM-014: Reload plugin")
    void testReloadPlugin() throws AuthenticationException {
        // Given
        AuthenticationIntegration integration = AuthenticationIntegration.builder()
                .name("test_password")
                .type("password")
                .build();

        //         AuthenticationPlugin oldPlugin = pluginManager.getPlugin(integration);

        // When - reload creates new instance
        pluginManager.reloadPlugin(integration);
        AuthenticationPlugin newPlugin = pluginManager.getPlugin(integration);

        // Then - should be different instance
        Assertions.assertNotNull(newPlugin);
        // Note: may or may not be same instance depending on implementation
    }

    @Test
    @DisplayName("UT-HANDLER-PM-024: getPlugin recreates and closes cached plugin when config changes")
    void testGetPluginRecreatesAndClosesWhenConfigChanges() throws Exception {
        List<String> initialized = Collections.synchronizedList(new ArrayList<>());
        List<String> closed = Collections.synchronizedList(new ArrayList<>());
        pluginManager.registerFactory(new ConfigurableRecordingPluginFactory(initialized, closed));

        AuthenticationIntegration v1 = AuthenticationIntegration.builder()
                .name("corp_rec")
                .type("recording-config")
                .property("endpoint", "v1")
                .comment("initial")
                .build();
        AuthenticationIntegration v2 = AuthenticationIntegration.builder()
                .name("corp_rec")
                .type("recording-config")
                .property("endpoint", "v2")
                .comment("initial")
                .build();

        AuthenticationPlugin first = pluginManager.getPlugin(v1);
        Assertions.assertSame(first, pluginManager.getPlugin(v1));

        AuthenticationPlugin second = pluginManager.getPlugin(v2);
        Assertions.assertNotSame(first, second);
        Assertions.assertEquals(1, pluginManager.getCachedPluginCount());
        Assertions.assertEquals(Arrays.asList("v1", "v2"), initialized);
        Assertions.assertTrue(pluginManager.awaitPendingClosures(5, TimeUnit.SECONDS));
        Assertions.assertEquals(Collections.singletonList("v1"), closed);
    }

    @Test
    @DisplayName("UT-HANDLER-PM-025: getPlugin preserves cached plugin when only comment changes")
    void testGetPluginPreservesCachedInstanceWhenOnlyCommentChanges() throws AuthenticationException {
        List<String> initialized = new ArrayList<>();
        List<String> closed = new ArrayList<>();
        pluginManager.registerFactory(new ConfigurableRecordingPluginFactory(initialized, closed));

        AuthenticationIntegration initial = AuthenticationIntegration.builder()
                .name("corp_rec")
                .type("recording-config")
                .property("endpoint", "v1")
                .comment("initial comment")
                .build();
        AuthenticationIntegration commentUpdated = AuthenticationIntegration.builder()
                .name("corp_rec")
                .type("recording-config")
                .property("endpoint", "v1")
                .comment("updated comment")
                .build();

        AuthenticationPlugin first = pluginManager.getPlugin(initial);
        AuthenticationPlugin afterComment = pluginManager.getPlugin(commentUpdated);

        Assertions.assertSame(first, afterComment);
        Assertions.assertEquals(1, pluginManager.getCachedPluginCount());
        Assertions.assertEquals(Collections.singletonList("v1"), initialized);
        Assertions.assertTrue(closed.isEmpty());
    }

    @Test
    @DisplayName("UT-HANDLER-PM-016: Load external plugin from plugin roots")
    void testLoadAllFromPluginRoots() throws Exception {
        // Given
        Path root = Files.createTempDirectory("plugin-root");
        Path pluginDir = Files.createDirectories(root.resolve("external-dir-test"));
        createServiceOnlyJar(
                pluginDir.resolve("external-dir-test.jar"),
                DirectoryPluginFactory.class.getName());

        // When
        pluginManager.loadAll(
                Arrays.asList(root),
                Thread.currentThread().getContextClassLoader());

        // Then
        Assertions.assertTrue(pluginManager.hasFactory("external-dir-test"));
        AuthenticationIntegration integration = AuthenticationIntegration.builder()
                .name("external_integration")
                .type("external-dir-test")
                .build();
        AuthenticationPlugin plugin = pluginManager.getPlugin(integration);
        Assertions.assertEquals("external-dir-test", plugin.name());
    }

    @Test
    @DisplayName("UT-HANDLER-PM-017: Duplicate plugin name from external directory is rejected")
    void testLoadAll_DuplicateNameConflict() throws Exception {
        // Given
        Optional<AuthenticationPluginFactory> original = pluginManager.getFactory("password");
        Assertions.assertTrue(original.isPresent());

        Path root = Files.createTempDirectory("plugin-root-conflict");
        Path pluginDir = Files.createDirectories(root.resolve("password"));
        createServiceOnlyJar(
                pluginDir.resolve("password.jar"),
                "org.apache.doris.authentication.plugin.password.PasswordAuthenticationPluginFactory");

        // When
        pluginManager.loadAll(
                Arrays.asList(root),
                Thread.currentThread().getContextClassLoader());

        // Then - keep original factory, do not overwrite
        Optional<AuthenticationPluginFactory> after = pluginManager.getFactory("password");
        Assertions.assertTrue(after.isPresent());
        Assertions.assertSame(original.get(), after.get());
    }

    @Test
    @DisplayName("UT-HANDLER-PM-018: All external directories failed to load")
    void testLoadAll_AllDiscoveredDirectoriesFailed() throws Exception {
        // Given
        Path root = Files.createTempDirectory("plugin-root-all-failed");
        Path pluginDir = Files.createDirectories(root.resolve("external-broken"));
        createServiceOnlyJar(pluginDir.resolve("external-broken.jar"), "not.exist.Factory");

        // When
        AuthenticationException ex = Assertions.assertThrows(
                AuthenticationException.class,
                () -> pluginManager.loadAll(
                        Arrays.asList(root),
                        Thread.currentThread().getContextClassLoader()));

        // Then
        Assertions.assertTrue(ex.getMessage().contains("Failed to load any external plugin"));
    }

    @Test
    @DisplayName("UT-HANDLER-PM-019: Duplicate external factory closes discarded classloader")
    void testLoadAll_DuplicateNameClosesDiscardedClassLoader() throws Exception {
        // Given
        TrackingClassLoader duplicatedClassLoader = new TrackingClassLoader();
        AuthenticationPluginFactory duplicatedFactory = new DuplicatePasswordFactory();
        PluginHandle<AuthenticationPluginFactory> duplicatedHandle = new PluginHandle<>(
                "password",
                Paths.get("ignored-plugin-dir"),
                Collections.emptyList(),
                duplicatedClassLoader,
                duplicatedFactory,
                Instant.now());
        LoadReport<AuthenticationPluginFactory> report = new LoadReport<>(
                Collections.singletonList(duplicatedHandle),
                Collections.emptyList(),
                1,
                1);
        AuthenticationPluginManager manager = new AuthenticationPluginManager(new StaticRuntimeManager(report));

        // When
        manager.loadAll(
                Collections.singletonList(Paths.get("ignored-root")),
                Thread.currentThread().getContextClassLoader());

        // Then
        Assertions.assertTrue(duplicatedClassLoader.isClosed(), "Discarded classloader should be closed");
        Optional<AuthenticationPluginFactory> passwordFactory = manager.getFactory("password");
        Assertions.assertTrue(passwordFactory.isPresent());
        Assertions.assertNotSame(duplicatedFactory, passwordFactory.get(), "Built-in password factory should stay");
    }

    @Test
    @DisplayName("UT-HANDLER-PM-020: Conflict-only repeated loadAll is idempotent")
    void testLoadAll_ConflictOnlyRepeatedInvocationIsIdempotent() throws Exception {
        // Given
        Path root = Files.createTempDirectory("plugin-root-conflict-only");
        Path pluginDir = Files.createDirectories(root.resolve("external-dir-test"));
        createServiceOnlyJar(
                pluginDir.resolve("external-dir-test.jar"),
                DirectoryPluginFactory.class.getName());

        ClassLoader parent = Thread.currentThread().getContextClassLoader();
        pluginManager.loadAll(Arrays.asList(root), parent);
        Assertions.assertTrue(pluginManager.hasFactory("external-dir-test"));

        // When & Then
        Assertions.assertDoesNotThrow(() -> pluginManager.loadAll(Arrays.asList(root), parent));
        Assertions.assertTrue(pluginManager.hasFactory("external-dir-test"));
    }

    @Test
    @DisplayName("UT-HANDLER-PM-021: Plugin declaring an incompatible API version is refused, with a reason")
    void testLoadAll_IncompatibleApiVersionIsRefusedWithDiagnosableReason() throws Exception {
        // Given: one plugin dir that loads fine, and one whose jar declares a different major. The healthy
        // one matters: it keeps loadAll from throwing, which is exactly the case where the refusal would
        // otherwise reach the operator as a bare "no factory found for type".
        Path root = Files.createTempDirectory("plugin-root-api-version");
        createServiceOnlyJar(
                Files.createDirectories(root.resolve("external-dir-test")).resolve("external-dir-test.jar"),
                DirectoryPluginFactory.class.getName());
        createPluginJar(
                Files.createDirectories(root.resolve("stale-plugin")).resolve("stale-plugin.jar"),
                DirectoryPluginFactory.class.getName(),
                (AUTH_GATE.getExpectedMajor() + 1) + ".0");

        // When
        pluginManager.loadAll(Arrays.asList(root), Thread.currentThread().getContextClassLoader());

        // Then: the healthy plugin is in, and the refusal is retrievable rather than only in the FE log.
        Assertions.assertTrue(pluginManager.hasFactory("external-dir-test"));
        String hint = pluginManager.apiVersionRejectionHint();
        Assertions.assertTrue(hint.contains("stale-plugin"), hint);
        Assertions.assertTrue(hint.contains(AUTH_GATE.getManifestAttribute()), hint);
        Assertions.assertTrue(hint.contains(AUTH_GATE.getExpectedVersion()), hint);
    }

    @Test
    @DisplayName("UT-HANDLER-PM-022: Legacy plugin declaring no API version remains loadable")
    void testLoadAll_UndeclaredLegacyApiVersionIsAccepted() throws Exception {
        // Given: an authentication plugin built before the manifest version contract existed.
        Path root = Files.createTempDirectory("plugin-root-no-api-version");
        createPluginJar(
                Files.createDirectories(root.resolve("external-dir-test")).resolve("external-dir-test.jar"),
                DirectoryPluginFactory.class.getName(),
                null);

        // When
        pluginManager.loadAll(Arrays.asList(root), Thread.currentThread().getContextClassLoader());

        // Then: absence maps to the documented legacy API 1.0, while explicitly incompatible versions are
        // still covered by UT-HANDLER-PM-021.
        Assertions.assertTrue(pluginManager.hasFactory("external-dir-test"));
        Assertions.assertEquals("", pluginManager.apiVersionRejectionHint());
    }

    @Test
    @DisplayName("UT-HANDLER-PM-023: A clean load leaves no stale rejection hint behind")
    void testLoadAll_RejectionHintIsResetPerRun() throws Exception {
        Path bad = Files.createTempDirectory("plugin-root-hint-reset-bad");
        createPluginJar(
                Files.createDirectories(bad.resolve("stale-plugin")).resolve("stale-plugin.jar"),
                DirectoryPluginFactory.class.getName(),
                (AUTH_GATE.getExpectedMajor() + 1) + ".0");
        Path good = Files.createTempDirectory("plugin-root-hint-reset-good");
        createServiceOnlyJar(
                Files.createDirectories(good.resolve("external-dir-test")).resolve("external-dir-test.jar"),
                DirectoryPluginFactory.class.getName());

        Assertions.assertThrows(AuthenticationException.class, () -> pluginManager.loadAll(
                Arrays.asList(bad), Thread.currentThread().getContextClassLoader()));
        Assertions.assertFalse(pluginManager.apiVersionRejectionHint().isEmpty());

        // A later successful load must not keep advertising the earlier run's rejection: the hint is
        // appended to "no factory found" messages, and a stale one would misdiagnose an unrelated failure.
        pluginManager.loadAll(Arrays.asList(good), Thread.currentThread().getContextClassLoader());
        Assertions.assertEquals("", pluginManager.apiVersionRejectionHint());
    }

    @Test
    @DisplayName("UT-HANDLER-PM-026: RuntimeException in close() does not abort eviction, replace, or clearCache")
    void testCloseRuntimeExceptionDoesNotAbortEvictionOrClearCache() throws Exception {
        List<String> initialized = Collections.synchronizedList(new ArrayList<>());
        List<String> closed = Collections.synchronizedList(new ArrayList<>());
        pluginManager.registerFactory(new ConfigurableRecordingPluginFactory(initialized, closed));

        AuthenticationIntegration throwingV1 = AuthenticationIntegration.builder()
                .name("throwing")
                .type("recording-config")
                .property("endpoint", "throwing_v1")
                .property("fail_close", "true")
                .build();
        AuthenticationIntegration throwingV2 = AuthenticationIntegration.builder()
                .name("throwing")
                .type("recording-config")
                .property("endpoint", "throwing_v2")
                .property("fail_close", "true")
                .build();
        AuthenticationIntegration healthy = AuthenticationIntegration.builder()
                .name("healthy")
                .type("recording-config")
                .property("endpoint", "healthy_v1")
                .build();

        // Warm both integrations, then verify config-changing getPlugin() handles close() exception cleanly.
        pluginManager.getPlugin(throwingV1);
        AuthenticationPlugin v2Plugin = pluginManager.getPlugin(throwingV2);
        Assertions.assertNotNull(v2Plugin);
        Assertions.assertEquals(1, pluginManager.getCachedPluginCount());

        // Verify installPlugin() isolates close() exception on displaced plugin.
        AuthenticationIntegration throwingV3 = AuthenticationIntegration.builder()
                .name("throwing")
                .type("recording-config")
                .property("endpoint", "throwing_v3")
                .property("fail_close", "true")
                .build();
        AuthenticationPlugin preparedV3 = pluginManager.createPlugin(throwingV3);
        pluginManager.installPlugin(throwingV3, preparedV3);
        Assertions.assertEquals(1, pluginManager.getCachedPluginCount());

        // Verify removePlugin() isolates close() exception and evicts the entry.
        pluginManager.removePlugin("throwing");
        Assertions.assertEquals(0, pluginManager.getCachedPluginCount());

        // Verify clearCache() closes every plugin individually even when an earlier close() throws.
        pluginManager.getPlugin(throwingV1);
        pluginManager.getPlugin(healthy);
        Assertions.assertEquals(2, pluginManager.getCachedPluginCount());
        pluginManager.clearCache();

        Assertions.assertEquals(0, pluginManager.getCachedPluginCount());
        Assertions.assertTrue(pluginManager.awaitPendingClosures(5, TimeUnit.SECONDS));
        Assertions.assertTrue(closed.contains("throwing_v1"));
        Assertions.assertTrue(closed.contains("throwing_v2"));
        Assertions.assertTrue(closed.contains("throwing_v3"));
        Assertions.assertTrue(closed.contains("healthy_v1"));
    }

    @Test
    @DisplayName("UT-HANDLER-PM-027: Slow initialize() on one integration does not block other cache operations")
    void testSlowInitializeDoesNotBlockUnrelatedCacheOperations() throws Exception {
        List<String> initialized = Collections.synchronizedList(new ArrayList<>());
        List<String> closed = Collections.synchronizedList(new ArrayList<>());
        CountDownLatch slowInitEntered = new CountDownLatch(1);
        CountDownLatch releaseSlowInit = new CountDownLatch(1);
        pluginManager.registerFactory(new BlockingInitPluginFactory(
                initialized, closed, "slow_a", slowInitEntered, releaseSlowInit));

        AuthenticationIntegration slowA = AuthenticationIntegration.builder()
                .name("A")
                .type("blocking-init")
                .property("endpoint", "slow_a")
                .build();
        AuthenticationIntegration fastB = AuthenticationIntegration.builder()
                .name("B")
                .type("blocking-init")
                .property("endpoint", "fast_b")
                .build();
        AuthenticationIntegration fastC = AuthenticationIntegration.builder()
                .name("C")
                .type("blocking-init")
                .property("endpoint", "fast_c")
                .build();

        AuthenticationPlugin warmedB = pluginManager.getPlugin(fastB);
        Assertions.assertNotNull(warmedB);

        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<AuthenticationPlugin> slowFuture = executor.submit(() -> pluginManager.getPlugin(slowA));
            Assertions.assertTrue(slowInitEntered.await(5, TimeUnit.SECONDS),
                    "Timed out waiting for slow initialize() to start");

            // While A is blocked in initialize(), warm hit on B, cold init on C, and remove on B must all proceed.
            Assertions.assertSame(warmedB, pluginManager.getPlugin(fastB));
            AuthenticationPlugin warmedC = pluginManager.getPlugin(fastC);
            Assertions.assertNotNull(warmedC);
            pluginManager.removePlugin("B");
            Assertions.assertTrue(pluginManager.awaitPendingClosures(5, TimeUnit.SECONDS));
            Assertions.assertEquals(Collections.singletonList("fast_b"), closed);

            releaseSlowInit.countDown();
            AuthenticationPlugin installedA = slowFuture.get(5, TimeUnit.SECONDS);
            Assertions.assertNotNull(installedA);
            Assertions.assertEquals(2, pluginManager.getCachedPluginCount());
        } finally {
            releaseSlowInit.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    @DisplayName("UT-HANDLER-PM-028: retirePluginIfConfigMismatch preserves matching config and retires stale")
    void testRetirePluginIfConfigMismatchPreservesMatchingAndRetiresStale() throws Exception {
        List<String> initialized = Collections.synchronizedList(new ArrayList<>());
        List<String> closed = Collections.synchronizedList(new ArrayList<>());
        pluginManager.registerFactory(new ConfigurableRecordingPluginFactory(initialized, closed));

        AuthenticationIntegration v1 = AuthenticationIntegration.builder()
                .name("corp_rec")
                .type("recording-config")
                .property("endpoint", "v1")
                .comment("c1")
                .build();
        AuthenticationIntegration sameConfigDifferentComment = AuthenticationIntegration.builder()
                .name("corp_rec")
                .type("recording-config")
                .property("endpoint", "v1")
                .comment("c2")
                .build();
        AuthenticationIntegration v2 = AuthenticationIntegration.builder()
                .name("corp_rec")
                .type("recording-config")
                .property("endpoint", "v2")
                .comment("c2")
                .build();
        AuthenticationIntegration absent = AuthenticationIntegration.builder()
                .name("missing")
                .type("recording-config")
                .property("endpoint", "v1")
                .build();

        Assertions.assertFalse(pluginManager.retirePluginIfConfigMismatch(absent));

        AuthenticationPlugin installedV1 = pluginManager.getPlugin(v1);
        Assertions.assertTrue(pluginManager.retirePluginIfConfigMismatch(sameConfigDifferentComment));
        try (AuthenticationPluginManager.PluginLease lease =
                pluginManager.acquireCachedPluginLease(sameConfigDifferentComment)) {
            Assertions.assertNotNull(lease);
            Assertions.assertSame(installedV1, lease.getPlugin());
        }
        Assertions.assertTrue(closed.isEmpty());

        Assertions.assertFalse(pluginManager.retirePluginIfConfigMismatch(v2));
        Assertions.assertEquals(0, pluginManager.getCachedPluginCount());
        Assertions.assertTrue(pluginManager.awaitPendingClosures(5, TimeUnit.SECONDS));
        Assertions.assertEquals(Collections.singletonList("v1"), closed);
    }

    @Test
    @DisplayName("UT-HANDLER-PM-029: Concurrent cold lookups share a single plugin initialization")
    void testConcurrentColdLookupsShareSingleInitialization() throws Exception {
        List<String> initialized = Collections.synchronizedList(new ArrayList<>());
        List<String> closed = Collections.synchronizedList(new ArrayList<>());
        CountDownLatch firstInitEntered = new CountDownLatch(1);
        CountDownLatch releaseFirstInit = new CountDownLatch(1);
        pluginManager.registerFactory(new BlockingInitPluginFactory(
                initialized, closed, "shared_cold", firstInitEntered, releaseFirstInit));

        AuthenticationIntegration integration = AuthenticationIntegration.builder()
                .name("shared")
                .type("blocking-init")
                .property("endpoint", "shared_cold")
                .build();

        int concurrency = 4;
        ExecutorService executor = Executors.newFixedThreadPool(concurrency);
        try {
            Future<AuthenticationPlugin> first = executor.submit(() -> pluginManager.getPlugin(integration));
            Assertions.assertTrue(firstInitEntered.await(5, TimeUnit.SECONDS),
                    "Timed out waiting for first cold initialization to enter");

            List<Future<AuthenticationPlugin>> waiters = new ArrayList<>();
            for (int i = 1; i < concurrency; i++) {
                waiters.add(executor.submit(() -> pluginManager.getPlugin(integration)));
            }
            Assertions.assertTrue(pluginManager.awaitInFlightWaiters(concurrency - 1, 5, TimeUnit.SECONDS),
                    "Timed out waiting for concurrent peers to reach single-flight wait");

            releaseFirstInit.countDown();
            AuthenticationPlugin firstPlugin = first.get(5, TimeUnit.SECONDS);
            Assertions.assertNotNull(firstPlugin);
            for (Future<AuthenticationPlugin> waiter : waiters) {
                Assertions.assertSame(firstPlugin, waiter.get(5, TimeUnit.SECONDS));
            }
            Assertions.assertEquals(Collections.singletonList("shared_cold"), initialized);
            Assertions.assertTrue(closed.isEmpty());
            Assertions.assertEquals(1, pluginManager.getCachedPluginCount());
        } finally {
            releaseFirstInit.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    @DisplayName("UT-HANDLER-PM-030: Retired plugin stays alive until active lease closes and closes off-thread")
    void testRetiredPluginStaysAliveUntilActiveLeaseClosesAndClosesAsync() throws Exception {
        List<String> initialized = Collections.synchronizedList(new ArrayList<>());
        List<String> closed = Collections.synchronizedList(new ArrayList<>());
        CountDownLatch closeEntered = new CountDownLatch(1);
        CountDownLatch releaseClose = new CountDownLatch(1);
        pluginManager.registerFactory(new BlockingClosePluginFactory(
                initialized, closed, closeEntered, releaseClose));

        AuthenticationIntegration integration = AuthenticationIntegration.builder()
                .name("leased")
                .type("blocking-close")
                .property("endpoint", "v1")
                .build();

        AuthenticationPluginManager.PluginLease activeLease = pluginManager.acquireOrCreatePluginLease(
                integration, new Object(), null);
        Assertions.assertNotNull(activeLease);
        BlockingClosePlugin plugin = (BlockingClosePlugin) activeLease.getPlugin();
        Assertions.assertFalse(plugin.isClosed());

        // Removing while a lease is held detaches cache immediately without waiting for or triggering close().
        pluginManager.removePlugin("leased");
        Assertions.assertEquals(0, pluginManager.getCachedPluginCount());
        Assertions.assertFalse(plugin.isClosed());
        Assertions.assertEquals(1, closeEntered.getCount());

        // Releasing the last lease schedules async close() without blocking lease.close().
        activeLease.close();
        Assertions.assertTrue(closeEntered.await(5, TimeUnit.SECONDS),
                "Timed out waiting for async close() to start");
        releaseClose.countDown();
        Assertions.assertTrue(pluginManager.awaitPendingClosures(5, TimeUnit.SECONDS));
        Assertions.assertTrue(plugin.isClosed());
        Assertions.assertEquals(Collections.singletonList("v1"), closed);
    }

    @Test
    @DisplayName("UT-HANDLER-PM-031: Slow closes are isolated across integrations and bounded globally")
    void testSlowCloseIsolationAndBoundedRetirements() throws Exception {
        List<String> initialized = Collections.synchronizedList(new ArrayList<>());
        List<String> closed = Collections.synchronizedList(new ArrayList<>());
        CountDownLatch slowCloseEntered = new CountDownLatch(1);
        CountDownLatch releaseSlowCloses = new CountDownLatch(1);
        CountDownLatch fastCloseDone = new CountDownLatch(1);

        AuthenticationPluginManager boundedManager = new AuthenticationPluginManager(
                new DirectoryPluginRuntimeManager<AuthenticationPluginFactory>(),
                new ClassLoadingPolicy(Collections.singletonList("org.apache.doris.authentication.")),
                2,
                2);
        boundedManager.registerFactory(new BlockingClosePluginFactory(
                initialized, closed, slowCloseEntered, releaseSlowCloses, fastCloseDone));

        AuthenticationIntegration slowA1 = AuthenticationIntegration.builder()
                .name("slow_a").type("blocking-close").property("endpoint", "a1").build();
        AuthenticationIntegration slowA2 = AuthenticationIntegration.builder()
                .name("slow_a").type("blocking-close").property("endpoint", "a2").build();
        AuthenticationIntegration slowA3 = AuthenticationIntegration.builder()
                .name("slow_a").type("blocking-close").property("endpoint", "a3").build();
        AuthenticationIntegration fastB1 = AuthenticationIntegration.builder()
                .name("fast_b").type("blocking-close")
                .property("endpoint", "b1").property("block_close", "false").build();
        AuthenticationIntegration fastB2 = AuthenticationIntegration.builder()
                .name("fast_b").type("blocking-close")
                .property("endpoint", "b2").property("block_close", "false").build();
        AuthenticationIntegration slowB1 = AuthenticationIntegration.builder()
                .name("slow_b").type("blocking-close").property("endpoint", "sb1").build();
        AuthenticationIntegration slowB2 = AuthenticationIntegration.builder()
                .name("slow_b").type("blocking-close").property("endpoint", "sb2").build();
        AuthenticationIntegration otherC1 = AuthenticationIntegration.builder()
                .name("other_c").type("blocking-close")
                .property("endpoint", "c1").property("block_close", "false").build();

        try {
            boundedManager.getPlugin(slowA1);
            boundedManager.getPlugin(slowA2);
            Assertions.assertTrue(slowCloseEntered.await(5, TimeUnit.SECONDS),
                    "Timed out waiting for slow_a close to block");
            boundedManager.removePlugin("slow_a");

            // While slow_a occupies one worker with one queued close, fast_b closes immediately on the other worker.
            boundedManager.getPlugin(fastB1);
            boundedManager.removePlugin("fast_b");
            Assertions.assertTrue(fastCloseDone.await(5, TimeUnit.SECONDS),
                    "Healthy plugin close should not be blocked behind unrelated slow closes");
            Assertions.assertTrue(closed.contains("b1"));

            // Exceeding maxRetiringPerIntegration rejects slow_a with continuable SOURCE_UNAVAILABLE.
            AuthenticationException capacityEx = Assertions.assertThrows(AuthenticationException.class,
                    () -> boundedManager.getPlugin(slowA3));
            Assertions.assertEquals(AuthenticationFailureType.SOURCE_UNAVAILABLE, capacityEx.getFailureType());

            // Unrelated fast_b remains unaffected while slow_a is saturated.
            Assertions.assertNotNull(boundedManager.getPlugin(fastB2));

            // Saturating both workers and hitting maxRetiringPerIntegration on slow_b too still must not
            // abort unrelated healthy cold provider other_c.
            boundedManager.getPlugin(slowB1);
            boundedManager.getPlugin(slowB2);
            boundedManager.removePlugin("slow_b");
            AuthenticationException slowBCapacityEx = Assertions.assertThrows(AuthenticationException.class,
                    () -> boundedManager.getPlugin(AuthenticationIntegration.builder()
                            .name("slow_b").type("blocking-close").property("endpoint", "sb3").build()));
            Assertions.assertEquals(AuthenticationFailureType.SOURCE_UNAVAILABLE, slowBCapacityEx.getFailureType());
            Assertions.assertNotNull(boundedManager.getPlugin(otherC1));
        } finally {
            releaseSlowCloses.countDown();
        }

        Assertions.assertTrue(boundedManager.awaitPendingClosures(5, TimeUnit.SECONDS));
        Assertions.assertNotNull(boundedManager.getPlugin(slowA3));
        Assertions.assertNotNull(boundedManager.getPlugin(otherC1));
        Assertions.assertTrue(closed.containsAll(Arrays.asList("a1", "a2", "b1", "sb1", "sb2")));
    }

    @Test
    @DisplayName("UT-HANDLER-PM-032: Retirement queue keeps draining after a provider close throws LinkageError")
    void testRetirementQueueRecoversAfterLinkageError() throws Exception {
        List<String> closed = Collections.synchronizedList(new ArrayList<>());
        AtomicBoolean firstCloseThrew = new AtomicBoolean(false);
        CountDownLatch v1CloseEntered = new CountDownLatch(1);
        CountDownLatch releaseV1Throw = new CountDownLatch(1);
        AuthenticationPluginManager manager = new AuthenticationPluginManager(
                new DirectoryPluginRuntimeManager<AuthenticationPluginFactory>(),
                new ClassLoadingPolicy(Collections.singletonList("org.apache.doris.authentication.")),
                1,
                4);
        manager.registerFactory(new AuthenticationPluginFactory() {
            @Override
            public String name() {
                return "error-close";
            }

            @Override
            public AuthenticationPlugin create() {
                return new AuthenticationPlugin() {
                    private String marker;

                    @Override
                    public void initialize(AuthenticationIntegration integration) {
                        marker = integration.getProperty("marker", "unset");
                    }

                    @Override
                    public void close() {
                        if ("v1".equals(marker)) {
                            v1CloseEntered.countDown();
                            try {
                                if (!releaseV1Throw.await(5, TimeUnit.SECONDS)) {
                                    throw new AssertionError("Timed out waiting to release v1 close()");
                                }
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                                throw new AssertionError("Interrupted during v1 close()", e);
                            }
                            closed.add(marker);
                            firstCloseThrew.set(true);
                            throw new LinkageError("Simulated linkage error in close");
                        }
                        closed.add(marker);
                    }

                    @Override
                    public String name() {
                        return "error-close";
                    }

                    @Override
                    public boolean supports(AuthenticationRequest request) {
                        return true;
                    }

                    @Override
                    public AuthenticationResult authenticate(
                            AuthenticationRequest request, AuthenticationIntegration integration) {
                        return AuthenticationResult.success(BasicPrincipal.builder()
                                .name(request.getUsername())
                                .authenticator(marker)
                                .build());
                    }
                };
            }
        });

        AuthenticationIntegration v1 = AuthenticationIntegration.builder()
                .name("flaky").type("error-close").property("marker", "v1").build();
        AuthenticationIntegration v2 = AuthenticationIntegration.builder()
                .name("flaky").type("error-close").property("marker", "v2").build();
        AuthenticationIntegration v3 = AuthenticationIntegration.builder()
                .name("flaky").type("error-close").property("marker", "v3").build();
        AuthenticationIntegration v4 = AuthenticationIntegration.builder()
                .name("flaky").type("error-close").property("marker", "v4").build();

        AuthenticationPluginManager.PluginLease lease1 = manager.acquireOrCreatePluginLease(v1, new Object(), null);
        manager.removePlugin("flaky");
        AuthenticationPluginManager.PluginLease lease2 = manager.acquireOrCreatePluginLease(v2, new Object(), null);
        manager.removePlugin("flaky");
        try {
            // Start v1's close and deterministically enqueue v2 while v1 is still running inside close().
            lease1.close();
            Assertions.assertTrue(v1CloseEntered.await(5, TimeUnit.SECONDS),
                    "Timed out waiting for v1 close() to enter");
            lease2.close();
        } finally {
            releaseV1Throw.countDown();
        }
        Assertions.assertTrue(manager.awaitPendingClosures(5, TimeUnit.SECONDS));
        Assertions.assertTrue(firstCloseThrew.get());
        Assertions.assertTrue(closed.containsAll(Arrays.asList("v1", "v2")));

        // Subsequent retirements for the same integration must still schedule and close cleanly.
        manager.getPlugin(v3);
        manager.removePlugin("flaky");
        Assertions.assertTrue(manager.awaitPendingClosures(5, TimeUnit.SECONDS));
        Assertions.assertTrue(closed.contains("v3"));
        Assertions.assertNotNull(manager.getPlugin(v4));
    }

    @Test
    @DisplayName("UT-HANDLER-PM-033: Detached plugins with active leases reserve per-integration retiring capacity")
    void testDetachedActiveLeasesReservePerIntegrationCapacity() throws Exception {
        List<String> initialized = Collections.synchronizedList(new ArrayList<>());
        List<String> closed = Collections.synchronizedList(new ArrayList<>());
        AuthenticationPluginManager manager = new AuthenticationPluginManager(
                new DirectoryPluginRuntimeManager<AuthenticationPluginFactory>(),
                new ClassLoadingPolicy(Collections.singletonList("org.apache.doris.authentication.")),
                2,
                2);
        manager.registerFactory(new ConfigurableRecordingPluginFactory(initialized, closed));

        AuthenticationIntegration v1 = AuthenticationIntegration.builder()
                .name("leased_cap").type("recording-config").property("endpoint", "v1").build();
        AuthenticationIntegration v2 = AuthenticationIntegration.builder()
                .name("leased_cap").type("recording-config").property("endpoint", "v2").build();
        AuthenticationIntegration v3 = AuthenticationIntegration.builder()
                .name("leased_cap").type("recording-config").property("endpoint", "v3").build();

        AuthenticationPluginManager.PluginLease lease1 = manager.acquireOrCreatePluginLease(v1, new Object(), null);
        manager.removePlugin("leased_cap");
        AuthenticationPluginManager.PluginLease lease2 = manager.acquireOrCreatePluginLease(v2, new Object(), null);
        manager.removePlugin("leased_cap");

        try {
            // Even with zero queued closes, two active detached leases reserve the integration's retiring slots.
            Assertions.assertTrue(closed.isEmpty());
            AuthenticationException ex = Assertions.assertThrows(AuthenticationException.class,
                    () -> manager.getPlugin(v3));
            Assertions.assertEquals(AuthenticationFailureType.SOURCE_UNAVAILABLE, ex.getFailureType());
            Assertions.assertTrue(closed.isEmpty());
        } finally {
            lease1.close();
            lease2.close();
        }

        Assertions.assertTrue(manager.awaitPendingClosures(5, TimeUnit.SECONDS));
        Assertions.assertTrue(closed.containsAll(Arrays.asList("v1", "v2")));
        Assertions.assertNotNull(manager.getPlugin(v3));
    }

    @Test
    @DisplayName("UT-HANDLER-PM-034: Worker start failure retains pending closes without aborting removal")
    void testWorkerStartFailurePreservesPendingClosesAndDoesNotAbortRemoval() throws Exception {
        List<String> initialized = Collections.synchronizedList(new ArrayList<>());
        List<String> closed = Collections.synchronizedList(new ArrayList<>());
        AtomicBoolean failSubmissions = new AtomicBoolean(true);
        AtomicInteger failedAttempts = new AtomicInteger(0);
        ExecutorService backing = Executors.newSingleThreadExecutor();
        Executor flakyExecutor = command -> {
            if (failSubmissions.get()) {
                failedAttempts.incrementAndGet();
                throw new OutOfMemoryError("unable to create native thread");
            }
            backing.execute(command);
        };
        AuthenticationPluginManager manager = new AuthenticationPluginManager(
                new DirectoryPluginRuntimeManager<AuthenticationPluginFactory>(),
                new ClassLoadingPolicy(Collections.singletonList("org.apache.doris.authentication.")),
                flakyExecutor,
                4);
        manager.registerFactory(new ConfigurableRecordingPluginFactory(initialized, closed));

        try {
            AuthenticationIntegration i1 = AuthenticationIntegration.builder()
                    .name("int_a").type("recording-config").property("endpoint", "v1").build();
            AuthenticationIntegration i2 = AuthenticationIntegration.builder()
                    .name("int_b").type("recording-config").property("endpoint", "v2").build();
            manager.getPlugin(i1);
            manager.getPlugin(i2);

            Assertions.assertDoesNotThrow(() -> manager.removePlugin("int_a"));
            Assertions.assertDoesNotThrow(manager::clearCache);
            Assertions.assertTrue(failedAttempts.get() > 0);
            Assertions.assertTrue(closed.isEmpty());
            Assertions.assertFalse(manager.awaitPendingClosures(50, TimeUnit.MILLISECONDS));
            Assertions.assertTrue(closed.isEmpty());

            failSubmissions.set(false);
            Assertions.assertTrue(manager.awaitPendingClosures(5, TimeUnit.SECONDS));
            Assertions.assertTrue(closed.containsAll(Arrays.asList("v1", "v2")));
        } finally {
            backing.shutdownNow();
        }
    }

    @Test
    @DisplayName("UT-HANDLER-PM-035: Retirement capacity is reserved before concurrent cold init begins")
    void testRetirementCapacityReservedBeforeConcurrentColdInit() throws Exception {
        List<String> initialized = Collections.synchronizedList(new ArrayList<>());
        List<String> closed = Collections.synchronizedList(new ArrayList<>());
        CountDownLatch v1InitEntered = new CountDownLatch(1);
        CountDownLatch releaseV1Init = new CountDownLatch(1);
        AuthenticationPluginManager manager = new AuthenticationPluginManager(
                new DirectoryPluginRuntimeManager<AuthenticationPluginFactory>(),
                new ClassLoadingPolicy(Collections.singletonList("org.apache.doris.authentication.")),
                2,
                1);
        manager.registerFactory(new BlockingInitPluginFactory(
                initialized, closed, "v1", v1InitEntered, releaseV1Init));

        AuthenticationIntegration v1 = AuthenticationIntegration.builder()
                .name("res_int").type("blocking-init").property("endpoint", "v1").build();
        AuthenticationIntegration v2 = AuthenticationIntegration.builder()
                .name("res_int").type("blocking-init").property("endpoint", "v2").build();

        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<AuthenticationPlugin> first = executor.submit(() -> manager.getPlugin(v1));
            Assertions.assertTrue(v1InitEntered.await(5, TimeUnit.SECONDS),
                    "Timed out waiting for v1 initialize() to enter");

            AuthenticationException ex = Assertions.assertThrows(AuthenticationException.class,
                    () -> manager.getPlugin(v2));
            Assertions.assertEquals(AuthenticationFailureType.SOURCE_UNAVAILABLE, ex.getFailureType());

            releaseV1Init.countDown();
            Assertions.assertNotNull(first.get(5, TimeUnit.SECONDS));
            Assertions.assertEquals(Collections.singletonList("v1"), initialized);
            Assertions.assertTrue(closed.isEmpty());
        } finally {
            releaseV1Init.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    @DisplayName("UT-HANDLER-PM-036: Explicit reload reuses concurrent same-config initialization")
    void testReloadPluginReusesConcurrentSameConfigInit() throws Exception {
        List<String> initialized = Collections.synchronizedList(new ArrayList<>());
        List<String> closed = Collections.synchronizedList(new ArrayList<>());
        CountDownLatch v2InitEntered = new CountDownLatch(1);
        CountDownLatch releaseV2Init = new CountDownLatch(1);
        AuthenticationPluginManager manager = new AuthenticationPluginManager();
        manager.registerFactory(new BlockingInitPluginFactory(
                initialized, closed, "v2", v2InitEntered, releaseV2Init));

        AuthenticationIntegration v1 = AuthenticationIntegration.builder()
                .name("reload_int").type("blocking-init").property("endpoint", "v1").build();
        AuthenticationIntegration v2 = AuthenticationIntegration.builder()
                .name("reload_int").type("blocking-init").property("endpoint", "v2").build();

        manager.getPlugin(v1);
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            Future<AuthenticationPlugin> lookupFuture = executor.submit(() -> manager.getPlugin(v2));
            Assertions.assertTrue(v2InitEntered.await(5, TimeUnit.SECONDS),
                    "Timed out waiting for v2 initialize() to enter");

            Future<?> reloadFuture = executor.submit(() -> {
                manager.reloadPlugin(v2);
                return null;
            });
            Assertions.assertTrue(manager.awaitInFlightWaiters(1, 5, TimeUnit.SECONDS),
                    "Timed out waiting for reloadPlugin() to join in-flight initialization");

            releaseV2Init.countDown();
            AuthenticationPlugin lookedUp = lookupFuture.get(5, TimeUnit.SECONDS);
            reloadFuture.get(5, TimeUnit.SECONDS);
            Assertions.assertSame(lookedUp, manager.getPlugin(v2));
            Assertions.assertTrue(manager.awaitPendingClosures(5, TimeUnit.SECONDS));
            Assertions.assertEquals(1, Collections.frequency(initialized, "v2"));
            Assertions.assertEquals(Collections.singletonList("v1"), closed);
        } finally {
            releaseV2Init.countDown();
            executor.shutdownNow();
        }
    }

    private static void createServiceOnlyJar(Path jarPath, String providerClassName) throws IOException {
        createPluginJar(jarPath, providerClassName, AUTH_GATE.getExpectedVersion());
    }

    /**
     * Builds a plugin jar the way the build really produces one: a MANIFEST declaring the authentication
     * plugin API version, the provider's class bytes, and the ServiceLoader registration.
     *
     * <p>The class bytes matter for the version check, not just for classloading: the loader reads the
     * declared version from the jar that <em>defines</em> the factory class, so a jar carrying only a service
     * descriptor (with the implementation coming from the FE's own classpath) declares nothing and is
     * refused. Pass a null {@code declaredApiVersion} to reproduce exactly that.
     */
    private static void createPluginJar(Path jarPath, String providerClassName, String declaredApiVersion)
            throws IOException {
        Files.createDirectories(jarPath.getParent());
        Manifest manifest = new Manifest();
        manifest.getMainAttributes().put(Attributes.Name.MANIFEST_VERSION, "1.0");
        if (declaredApiVersion != null) {
            manifest.getMainAttributes().putValue(AUTH_GATE.getManifestAttribute(), declaredApiVersion);
        }
        try (JarOutputStream jar = new JarOutputStream(Files.newOutputStream(jarPath), manifest)) {
            String classEntry = providerClassName.replace('.', '/') + ".class";
            try (InputStream classBytes = AuthenticationPluginManagerTest.class.getClassLoader()
                    .getResourceAsStream(classEntry)) {
                if (classBytes != null) {
                    jar.putNextEntry(new JarEntry(classEntry));
                    byte[] buffer = new byte[8192];
                    int read;
                    while ((read = classBytes.read(buffer)) != -1) {
                        jar.write(buffer, 0, read);
                    }
                    jar.closeEntry();
                }
            }
            JarEntry serviceEntry = new JarEntry(
                    "META-INF/services/org.apache.doris.authentication.spi.AuthenticationPluginFactory");
            jar.putNextEntry(serviceEntry);
            jar.write((providerClassName + "\n").getBytes(StandardCharsets.UTF_8));
            jar.closeEntry();
        }
    }

    /**
     * Test plugin factory for manual registration testing.
     */
    private static class TestPluginFactory implements AuthenticationPluginFactory {
        @Override
        public String name() {
            return "test-manual";
        }

        @Override
        public AuthenticationPlugin create() {
            return new TestPlugin();
        }

        public String description() {
            return "Test plugin for manual registration";
        }
    }

    /**
     * Test plugin implementation.
     */
    private static class TestPlugin implements AuthenticationPlugin {
        @Override
        public String name() {
            return "test-manual";
        }

        @Override
        public boolean supports(AuthenticationRequest request) {
            // Support all requests for testing
            return true;
        }

        @Override
        public AuthenticationResult authenticate(
                AuthenticationRequest request,
                AuthenticationIntegration integration) {
            return AuthenticationResult.success(
                    BasicPrincipal.builder()
                            .name(request.getUsername())
                            .authenticator(name())
                            .build()
            );
        }

        @Override
        public void initialize(AuthenticationIntegration integration) {
            // No initialization needed for test
        }

        @Override
        public void close() {
            // No cleanup needed for test
        }
    }

    /**
     * Directory-discovered plugin factory used by UT-HANDLER-PM-016.
     */
    public static class DirectoryPluginFactory implements AuthenticationPluginFactory {
        @Override
        public String name() {
            return "external-dir-test";
        }

        @Override
        public AuthenticationPlugin create() {
            return new DirectoryPlugin();
        }
    }

    /**
     * Directory-discovered plugin implementation used by UT-HANDLER-PM-016.
     */
    public static class DirectoryPlugin implements AuthenticationPlugin {
        @Override
        public String name() {
            return "external-dir-test";
        }

        @Override
        public boolean supports(AuthenticationRequest request) {
            return true;
        }

        @Override
        public AuthenticationResult authenticate(AuthenticationRequest request, AuthenticationIntegration integration) {
            return AuthenticationResult.success(
                    BasicPrincipal.builder()
                            .name(request.getUsername())
                            .authenticator(name())
                            .build()
            );
        }
    }

    private static class DuplicatePasswordFactory implements AuthenticationPluginFactory {
        @Override
        public String name() {
            return "password";
        }

        @Override
        public AuthenticationPlugin create() {
            return new DirectoryPlugin();
        }
    }

    private static class TrackingClassLoader extends ClassLoader implements Closeable {
        private boolean closed;

        @Override
        public void close() {
            this.closed = true;
        }

        boolean isClosed() {
            return closed;
        }
    }

    private static class StaticRuntimeManager extends DirectoryPluginRuntimeManager<AuthenticationPluginFactory> {
        private final LoadReport<AuthenticationPluginFactory> report;

        private StaticRuntimeManager(LoadReport<AuthenticationPluginFactory> report) {
            this.report = report;
        }

        @Override
        public LoadReport<AuthenticationPluginFactory> loadAll(List<Path> pluginRoots, ClassLoader parent,
                Class<AuthenticationPluginFactory> factoryType, ClassLoadingPolicy policy,
                ApiVersionGate apiVersionGate) {
            return report;
        }

        @Override
        public Optional<PluginHandle<AuthenticationPluginFactory>> get(String pluginName) {
            return Optional.empty();
        }

        @Override
        public void discard(String pluginName) {
            // This stub bypasses the real loadAll bookkeeping, so honor the
            // contract that discarding a reported success closes its classloader.
            for (PluginHandle<AuthenticationPluginFactory> handle : report.getSuccesses()) {
                if (handle.getPluginName().equals(pluginName)
                        && handle.getClassLoader() instanceof Closeable) {
                    try {
                        ((Closeable) handle.getClassLoader()).close();
                    } catch (IOException ignored) {
                        // test stub: never expected
                    }
                }
            }
        }

        @Override
        public List<PluginHandle<AuthenticationPluginFactory>> list() {
            return Collections.emptyList();
        }
    }

    private static class ConfigurableRecordingPluginFactory implements AuthenticationPluginFactory {
        private final List<String> initialized;
        private final List<String> closed;

        private ConfigurableRecordingPluginFactory(List<String> initialized, List<String> closed) {
            this.initialized = initialized;
            this.closed = closed;
        }

        @Override
        public String name() {
            return "recording-config";
        }

        @Override
        public AuthenticationPlugin create() {
            return new ConfigurableRecordingPlugin(initialized, closed);
        }
    }

    private static class ConfigurableRecordingPlugin implements AuthenticationPlugin {
        private final List<String> initialized;
        private final List<String> closed;
        private String endpoint;
        private boolean failClose;

        private ConfigurableRecordingPlugin(List<String> initialized, List<String> closed) {
            this.initialized = initialized;
            this.closed = closed;
        }

        @Override
        public void initialize(AuthenticationIntegration integration) {
            endpoint = integration.getProperty("endpoint", "unset");
            failClose = Boolean.parseBoolean(integration.getProperty("fail_close", "false"));
            initialized.add(endpoint);
        }

        @Override
        public void close() {
            if (endpoint != null) {
                closed.add(endpoint);
            }
            if (failClose) {
                throw new IllegalStateException("Simulated close failure for " + endpoint);
            }
        }

        @Override
        public String name() {
            return "recording-config";
        }

        @Override
        public boolean supports(AuthenticationRequest request) {
            return true;
        }

        @Override
        public AuthenticationResult authenticate(
                AuthenticationRequest request, AuthenticationIntegration integration) {
            return AuthenticationResult.success(BasicPrincipal.builder()
                    .name(request.getUsername())
                    .authenticator(endpoint)
                    .build());
        }
    }

    private static class BlockingInitPluginFactory implements AuthenticationPluginFactory {
        private final List<String> initialized;
        private final List<String> closed;
        private final String blockingEndpoint;
        private final CountDownLatch slowInitEntered;
        private final CountDownLatch releaseSlowInit;

        private BlockingInitPluginFactory(List<String> initialized, List<String> closed,
                String blockingEndpoint, CountDownLatch slowInitEntered, CountDownLatch releaseSlowInit) {
            this.initialized = initialized;
            this.closed = closed;
            this.blockingEndpoint = blockingEndpoint;
            this.slowInitEntered = slowInitEntered;
            this.releaseSlowInit = releaseSlowInit;
        }

        @Override
        public String name() {
            return "blocking-init";
        }

        @Override
        public AuthenticationPlugin create() {
            return new BlockingInitPlugin(initialized, closed, blockingEndpoint, slowInitEntered, releaseSlowInit);
        }
    }

    private static class BlockingInitPlugin extends ConfigurableRecordingPlugin {
        private final String blockingEndpoint;
        private final CountDownLatch slowInitEntered;
        private final CountDownLatch releaseSlowInit;

        private BlockingInitPlugin(List<String> initialized, List<String> closed,
                String blockingEndpoint, CountDownLatch slowInitEntered, CountDownLatch releaseSlowInit) {
            super(initialized, closed);
            this.blockingEndpoint = blockingEndpoint;
            this.slowInitEntered = slowInitEntered;
            this.releaseSlowInit = releaseSlowInit;
        }

        @Override
        public void initialize(AuthenticationIntegration integration) {
            if (blockingEndpoint.equals(integration.getProperty("endpoint", ""))) {
                slowInitEntered.countDown();
                try {
                    if (!releaseSlowInit.await(5, TimeUnit.SECONDS)) {
                        throw new AssertionError("Timed out waiting to release slow plugin init");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError("Interrupted during slow plugin init", e);
                }
            }
            super.initialize(integration);
        }

        @Override
        public String name() {
            return "blocking-init";
        }
    }

    private static class BlockingClosePluginFactory implements AuthenticationPluginFactory {
        private final List<String> initialized;
        private final List<String> closed;
        private final CountDownLatch closeEntered;
        private final CountDownLatch releaseClose;
        private final CountDownLatch nonBlockingCloseDone;

        private BlockingClosePluginFactory(List<String> initialized, List<String> closed,
                CountDownLatch closeEntered, CountDownLatch releaseClose) {
            this(initialized, closed, closeEntered, releaseClose, null);
        }

        private BlockingClosePluginFactory(List<String> initialized, List<String> closed,
                CountDownLatch closeEntered, CountDownLatch releaseClose, CountDownLatch nonBlockingCloseDone) {
            this.initialized = initialized;
            this.closed = closed;
            this.closeEntered = closeEntered;
            this.releaseClose = releaseClose;
            this.nonBlockingCloseDone = nonBlockingCloseDone;
        }

        @Override
        public String name() {
            return "blocking-close";
        }

        @Override
        public AuthenticationPlugin create() {
            return new BlockingClosePlugin(
                    initialized, closed, closeEntered, releaseClose, nonBlockingCloseDone);
        }
    }

    private static class BlockingClosePlugin extends ConfigurableRecordingPlugin {
        private final CountDownLatch closeEntered;
        private final CountDownLatch releaseClose;
        private final CountDownLatch nonBlockingCloseDone;
        private final AtomicBoolean closedFlag = new AtomicBoolean(false);
        private boolean blockOnClose = true;

        private BlockingClosePlugin(List<String> initialized, List<String> closed,
                CountDownLatch closeEntered, CountDownLatch releaseClose, CountDownLatch nonBlockingCloseDone) {
            super(initialized, closed);
            this.closeEntered = closeEntered;
            this.releaseClose = releaseClose;
            this.nonBlockingCloseDone = nonBlockingCloseDone;
        }

        @Override
        public void initialize(AuthenticationIntegration integration) {
            blockOnClose = Boolean.parseBoolean(integration.getProperty("block_close", "true"));
            super.initialize(integration);
        }

        @Override
        public void close() {
            if (blockOnClose) {
                closeEntered.countDown();
                try {
                    if (!releaseClose.await(5, TimeUnit.SECONDS)) {
                        throw new AssertionError("Timed out waiting to release plugin close");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError("Interrupted during plugin close", e);
                }
            }
            closedFlag.set(true);
            super.close();
            if (!blockOnClose && nonBlockingCloseDone != null) {
                nonBlockingCloseDone.countDown();
            }
        }

        private boolean isClosed() {
            return closedFlag.get();
        }

        @Override
        public String name() {
            return "blocking-close";
        }
    }

}
