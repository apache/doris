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
import org.apache.doris.authentication.spi.AuthenticationPlugin;
import org.apache.doris.authentication.spi.AuthenticationPluginFactory;
import org.apache.doris.extension.loader.ApiVersionGate;
import org.apache.doris.extension.loader.ClassLoadingPolicy;
import org.apache.doris.extension.loader.DirectoryPluginRuntimeManager;
import org.apache.doris.extension.loader.LoadFailure;
import org.apache.doris.extension.loader.LoadReport;
import org.apache.doris.extension.loader.PluginHandle;
import org.apache.doris.extension.loader.PluginRegistry;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.ServiceLoader;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Manager for authentication plugins.
 *
 * <p>Responsibilities:
 * <ul>
 *   <li>Discover built-in and external {@link AuthenticationPluginFactory}</li>
 *   <li>Create and cache {@link AuthenticationPlugin} instances by integration name</li>
 *   <li>Expose plugin lookup for {@link AuthenticationService}</li>
 * </ul>
 *
 * <p>V1 scope:
 * <ul>
 *   <li>Supports external plugin loading via plugin roots</li>
 *   <li>Does not support plugin reload/unload</li>
 * </ul>
 */
public class AuthenticationPluginManager {
    private static final Logger LOG = LogManager.getLogger(AuthenticationPluginManager.class);
    private static final List<String> AUTH_PARENT_FIRST_PREFIXES =
            Collections.singletonList("org.apache.doris.authentication.");

    /** Family label in the process-wide {@link PluginRegistry}. */
    private static final String PLUGIN_FAMILY = "AUTHENTICATION";
    private static final String LEGACY_UNVERSIONED_API_VERSION = "1.0";

    /**
     * The authentication plugin API contract this FE serves. Built from the version filtered into
     * fe-authentication-spi at build time, anchored on {@link AuthenticationPluginFactory} so that it is read
     * from the very artifact carrying the SPI. A missing or malformed resource is a build defect and fails
     * class initialization loudly rather than degrading into a check that admits everything. Authentication
     * plugins shipped before the manifest contract are treated as API 1.0 for upgrade compatibility; explicit
     * malformed or incompatible declarations remain rejected.
     */
    private static final ApiVersionGate API_VERSION_GATE =
            ApiVersionGate.forFamilyAllowingUnversioned(
                    "authentication", AuthenticationPluginFactory.class, LEGACY_UNVERSIONED_API_VERSION);

    /** Factories by plugin name (e.g., "ldap", "oidc", "password") */
    private final Map<String, AuthenticationPluginFactory> factories = new ConcurrentHashMap<>();

    /**
     * Plugins the last {@link #loadAll} refused on their declared API version, newest run only.
     *
     * <p>Authentication is the one family that loads lazily and reports "no factory for this type" from a
     * different place than the load itself. Without this, an operator whose plugin was refused on its version
     * sees only "not found", with the actual reason buried in an FE log line — so the reason is kept here and
     * appended to that exception (see {@link #apiVersionRejectionHint()}).
     */
    private final List<String> apiVersionRejections = new CopyOnWriteArrayList<>();

    private static final Object DIRECT_GENERATION_TOKEN = new Object();
    private static final int DEFAULT_MAX_RETIREMENT_WORKERS = 8;
    private static final int DEFAULT_MAX_RETIRING_PER_INTEGRATION = 4;
    private static final int DEFAULT_MAX_TOTAL_RETIRING = 64;

    /** Plugin instances by integration name */
    private final Map<String, ManagedPlugin> pluginByIntegration = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<InFlightKey, CompletableFuture<ManagedPlugin>> inFlightInits =
            new ConcurrentHashMap<>();
    private final Object retirementMonitor = new Object();
    private final Map<String, PerIntegrationCloseQueue> closeQueues = new HashMap<>();
    private int totalRetiringCount = 0;
    private int pendingClosures = 0;
    private final Object inFlightWaiterMonitor = new Object();
    private int inFlightWaiters = 0;

    private final DirectoryPluginRuntimeManager<AuthenticationPluginFactory> runtimeManager;
    private final ClassLoadingPolicy classLoadingPolicy;
    private final Executor retirementExecutor;
    private final int maxRetiringPerIntegration;
    private final int maxTotalRetiring;

    private static Executor createRetirementExecutor(int maxWorkers) {
        ThreadPoolExecutor executor = new ThreadPoolExecutor(
                maxWorkers,
                maxWorkers,
                30L,
                TimeUnit.SECONDS,
                new LinkedBlockingQueue<>(),
                runnable -> {
                    Thread thread = new Thread(runnable, "auth-plugin-retirement");
                    thread.setDaemon(true);
                    return thread;
                });
        executor.allowCoreThreadTimeOut(true);
        return executor;
    }

    public AuthenticationPluginManager() {
        this(new DirectoryPluginRuntimeManager<AuthenticationPluginFactory>());
    }

    public AuthenticationPluginManager(DirectoryPluginRuntimeManager<AuthenticationPluginFactory> runtimeManager) {
        this(runtimeManager, new ClassLoadingPolicy(AUTH_PARENT_FIRST_PREFIXES));
    }

    public AuthenticationPluginManager(DirectoryPluginRuntimeManager<AuthenticationPluginFactory> runtimeManager,
            ClassLoadingPolicy classLoadingPolicy) {
        this(runtimeManager, classLoadingPolicy,
                DEFAULT_MAX_RETIREMENT_WORKERS, DEFAULT_MAX_RETIRING_PER_INTEGRATION, DEFAULT_MAX_TOTAL_RETIRING);
    }

    AuthenticationPluginManager(DirectoryPluginRuntimeManager<AuthenticationPluginFactory> runtimeManager,
            ClassLoadingPolicy classLoadingPolicy,
            int maxRetirementWorkers,
            int maxRetiringPerIntegration,
            int maxTotalRetiring) {
        this(runtimeManager,
                classLoadingPolicy,
                createRetirementExecutor(validatePositive(maxRetirementWorkers, "maxRetirementWorkers")),
                maxRetiringPerIntegration,
                maxTotalRetiring);
    }

    AuthenticationPluginManager(DirectoryPluginRuntimeManager<AuthenticationPluginFactory> runtimeManager,
            ClassLoadingPolicy classLoadingPolicy,
            Executor retirementExecutor,
            int maxRetiringPerIntegration,
            int maxTotalRetiring) {
        this.runtimeManager = Objects.requireNonNull(runtimeManager, "runtimeManager");
        this.classLoadingPolicy = classLoadingPolicy != null
                ? classLoadingPolicy
                : ClassLoadingPolicy.defaultPolicy();
        this.retirementExecutor = Objects.requireNonNull(retirementExecutor, "retirementExecutor");
        this.maxRetiringPerIntegration = validatePositive(
                maxRetiringPerIntegration, "maxRetiringPerIntegration");
        this.maxTotalRetiring = validatePositive(
                maxTotalRetiring, "maxTotalRetiring");

        ServiceLoader.load(AuthenticationPluginFactory.class)
                .forEach(factory -> {
                    try {
                        // Snapshot self-reported metadata before publishing the factory so
                        // one throwing implementation is rejected cleanly. The registry is
                        // first-wins on (family, name), so re-registration from another
                        // manager instance is a quiet no-op. First registration also wins
                        // here, keeping the executable factory and the inventory row the
                        // same plugin.
                        PluginRegistry.getInstance().registerBuiltin(PLUGIN_FAMILY, factory);
                        if (factories.putIfAbsent(factory.name(), factory) != null) {
                            LOG.warn("Skip duplicated built-in authentication plugin name: {}", factory.name());
                        }
                    } catch (RuntimeException e) {
                        LOG.warn("Skip built-in authentication plugin factory {}: self-reported metadata failed",
                                factory.getClass().getName(), e);
                    }
                });
    }

    /**
     * Register/override a factory programmatically (useful for tests).
     *
     * @param factory the factory to register
     */
    public void registerFactory(AuthenticationPluginFactory factory) {
        Objects.requireNonNull(factory, "factory");
        factories.put(factory.name(), factory);
    }

    /**
     * Load external authentication plugins from plugin roots using directory convention:
     * pluginDir/*.jar + pluginDir/lib/*.jar.
     *
     * <p>Behavior:
     * <ul>
     *   <li>Only direct subdirectories under each root are treated as plugin directories.</li>
     *   <li>Single directory failure does not stop other directories from loading.</li>
     *   <li>If no external plugin is loaded and all discovered directories fail, throws exception.</li>
     * </ul>
     *
     * @param pluginRoots plugin root directories
     * @param parent parent classloader
     * @throws AuthenticationException when all discovered plugin directories fail to load
     */
    public void loadAll(List<Path> pluginRoots, ClassLoader parent) throws AuthenticationException {
        Objects.requireNonNull(pluginRoots, "pluginRoots");
        Objects.requireNonNull(parent, "parent");

        LoadReport<AuthenticationPluginFactory> report = runtimeManager.loadAll(
                pluginRoots,
                parent,
                AuthenticationPluginFactory.class,
                classLoadingPolicy,
                API_VERSION_GATE);

        apiVersionRejections.clear();
        for (LoadFailure failure : report.getFailures()) {
            LOG.warn("Skip plugin directory due to load failure: pluginDir={}, stage={}, message={}",
                    failure.getPluginDir(), failure.getStage(), failure.getMessage(), failure.getCause());
            if (LoadFailure.STAGE_API_VERSION.equals(failure.getStage())) {
                apiVersionRejections.add(failure.getMessage());
            }
        }

        int loadedPlugins = 0;
        for (PluginHandle<AuthenticationPluginFactory> handle : report.getSuccesses()) {
            String pluginName = handle.getPluginName();
            AuthenticationPluginFactory existing = factories.putIfAbsent(pluginName, handle.getFactory());
            if (existing != null) {
                // Remove the rejected handle from the runtime manager too, so its
                // classloader is not retained for the FE lifetime.
                runtimeManager.discard(pluginName);
                LOG.warn("Skip duplicated plugin name: {} from directory {}", pluginName, handle.getPluginDir());
                continue;
            }
            loadedPlugins++;
            PluginRegistry.getInstance().registerExternal(PLUGIN_FAMILY, handle);
            LOG.info("Loaded external authentication plugin: name={}, pluginDir={}, jarCount={}",
                    pluginName, handle.getPluginDir(), handle.getResolvedJars().size());
        }

        LoadFailure firstNonConflictFailure = firstNonConflictFailure(report.getFailures());
        if (report.getDirsScanned() > 0 && loadedPlugins == 0 && firstNonConflictFailure != null) {
            throw new AuthenticationException(
                    "Failed to load any external plugin from pluginRoots: stage="
                            + firstNonConflictFailure.getStage()
                            + ", pluginDir=" + firstNonConflictFailure.getPluginDir()
                            + ", message=" + firstNonConflictFailure.getMessage(),
                    firstNonConflictFailure.getCause());
        }
    }

    /**
     * A clause naming any plugin the last {@link #loadAll} refused on its declared API version, or the empty
     * string when there was none.
     *
     * <p>Callers append this to their "no factory for type X" exception. A plugin directory that loaded some
     * other plugin successfully does not throw from {@code loadAll} at all, so without this the version
     * rejection would never reach the user — exactly the undiagnosable case this exists to prevent.
     */
    public String apiVersionRejectionHint() {
        if (apiVersionRejections.isEmpty()) {
            return "";
        }
        return ". Note that " + apiVersionRejections.size()
                + " plugin(s) were refused on their declared API version: "
                + String.join("; ", apiVersionRejections);
    }

    private static LoadFailure firstNonConflictFailure(List<LoadFailure> failures) {
        for (LoadFailure failure : failures) {
            if (!LoadFailure.STAGE_CONFLICT.equals(failure.getStage())) {
                return failure;
            }
        }
        return null;
    }

    /**
     * Get a factory by plugin name.
     *
     * @param pluginName the plugin name
     * @return the factory, or empty if not found
     */
    public Optional<AuthenticationPluginFactory> getFactory(String pluginName) {
        return Optional.ofNullable(factories.get(pluginName));
    }

    /**
     * Check if a factory exists for the given plugin name.
     *
     * @param pluginName the plugin name
     * @return true if factory exists
     */
    public boolean hasFactory(String pluginName) {
        return factories.containsKey(pluginName);
    }

    /**
     * Acquire a lease on the cached plugin if present and its runtime config matches {@code integration}.
     *
     * <p>The returned lease keeps the plugin alive (deferring {@code close()}) until closed by the caller.
     *
     * @param integration authentication integration
     * @return active plugin lease, or null if absent or config-mismatched
     */
    public PluginLease acquireCachedPluginLease(AuthenticationIntegration integration) {
        Objects.requireNonNull(integration, "integration");
        ManagedPlugin existing = pluginByIntegration.get(integration.getName());
        if (existing != null && existing.matchesConfig(integration)) {
            return existing.tryAcquireLease();
        }
        return null;
    }

    /**
     * Acquire an active lease for an already cached plugin or initialize one via single-flight coordination.
     *
     * <p>Factory creation, validation, and initialization run outside both cache locks and share at most one
     * in-flight attempt per {@code (integration name, type, properties, generationToken)}.
     *
     * @param integration authentication integration
     * @param generationToken caller-supplied generation token used to coalesce identical cold loads
     * @param publicationGuard optional guard executed when publishing into the cache (may be null)
     * @return active lease, or null if publication was rejected by {@code publicationGuard} or immediately retired
     * @throws AuthenticationException if plugin creation/initialization fails
     */
    public PluginLease acquireOrCreatePluginLease(
            AuthenticationIntegration integration, Object generationToken, PublicationGuard publicationGuard)
            throws AuthenticationException {
        Objects.requireNonNull(integration, "integration");
        Objects.requireNonNull(generationToken, "generationToken");

        PluginLease cached = acquireCachedPluginLease(integration);
        if (cached != null) {
            return cached;
        }

        InFlightKey key = new InFlightKey(integration, generationToken);
        CompletableFuture<ManagedPlugin> ownFuture = new CompletableFuture<>();
        CompletableFuture<ManagedPlugin> existingFuture = inFlightInits.putIfAbsent(key, ownFuture);
        if (existingFuture != null) {
            ManagedPlugin shared = awaitInFlightPlugin(integration.getName(), existingFuture);
            return shared == null ? null : shared.tryAcquireLease();
        }

        ManagedPlugin created = null;
        ManagedPlugin active = null;
        ManagedPlugin displaced = null;
        PluginLease winnerLease = null;
        boolean published = false;
        try {
            PluginLease rechecked = acquireCachedPluginLease(integration);
            if (rechecked != null) {
                published = true;
                inFlightInits.remove(key, ownFuture);
                ownFuture.complete(rechecked.managed);
                return rechecked;
            }

            AuthenticationPlugin plugin = createAndInit(integration);
            created = new ManagedPlugin(integration, plugin, this);
            ManagedPlugin candidate = created;

            PublishOutcome publishOutcome = new PublishOutcome();
            Runnable publishAction = () -> {
                synchronized (pluginByIntegration) {
                    ManagedPlugin existing = pluginByIntegration.get(integration.getName());
                    if (existing != null && existing.matchesConfig(integration)) {
                        PluginLease existingLease = existing.tryAcquireLease();
                        if (existingLease != null) {
                            publishOutcome.active = existing;
                            publishOutcome.winnerLease = existingLease;
                            publishOutcome.displaced = candidate;
                            return;
                        }
                    }
                    PluginLease candidateLease = candidate.tryAcquireLease();
                    pluginByIntegration.put(integration.getName(), candidate);
                    publishOutcome.active = candidate;
                    publishOutcome.winnerLease = candidateLease;
                    publishOutcome.displaced = existing;
                }
            };

            boolean current = publicationGuard == null
                    ? runPublishAction(publishAction)
                    : publicationGuard.runIfCurrent(publishAction);

            if (!current) {
                inFlightInits.remove(key, ownFuture);
                ownFuture.complete(null);
                candidate.retire();
                published = true;
                return null;
            }

            active = publishOutcome.active;
            winnerLease = publishOutcome.winnerLease;
            displaced = publishOutcome.displaced;
            published = true;
            inFlightInits.remove(key, ownFuture);
            ownFuture.complete(active);
            if (displaced != null) {
                displaced.retire();
            }
            return winnerLease;
        } catch (Throwable t) {
            inFlightInits.remove(key, ownFuture);
            ownFuture.completeExceptionally(t);
            if (created != null && !published) {
                created.retire();
            }
            if (t instanceof AuthenticationException) {
                throw (AuthenticationException) t;
            }
            if (t instanceof RuntimeException) {
                throw (RuntimeException) t;
            }
            if (t instanceof Error) {
                throw (Error) t;
            }
            throw new AuthenticationException(
                    "Failed to initialize authentication plugin for integration: " + integration.getName(),
                    t,
                    AuthenticationFailureType.INTERNAL_ERROR);
        }
    }

    private static boolean runPublishAction(Runnable publishAction) {
        publishAction.run();
        return true;
    }

    private ManagedPlugin awaitInFlightPlugin(
            String integrationName, CompletableFuture<ManagedPlugin> future) throws AuthenticationException {
        synchronized (inFlightWaiterMonitor) {
            inFlightWaiters++;
            inFlightWaiterMonitor.notifyAll();
        }
        try {
            return future.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AuthenticationException(
                    "Interrupted while initializing authentication plugin for integration: " + integrationName,
                    e,
                    AuthenticationFailureType.INTERNAL_ERROR);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof AuthenticationException) {
                throw (AuthenticationException) cause;
            }
            if (cause instanceof RuntimeException) {
                throw (RuntimeException) cause;
            }
            if (cause instanceof Error) {
                throw (Error) cause;
            }
            throw new AuthenticationException(
                    "Failed to initialize authentication plugin for integration: " + integrationName,
                    cause,
                    AuthenticationFailureType.INTERNAL_ERROR);
        } finally {
            synchronized (inFlightWaiterMonitor) {
                inFlightWaiters--;
                inFlightWaiterMonitor.notifyAll();
            }
        }
    }

    /**
     * Wait until at least {@code minWaiters} callers are awaiting an in-flight single-flight initialization.
     *
     * @param minWaiters minimum concurrent waiting callers required
     * @param timeout maximum duration to wait
     * @param unit time unit for {@code timeout}
     * @return true if the required number of waiters arrived before timeout
     * @throws InterruptedException if interrupted while waiting
     */
    public boolean awaitInFlightWaiters(int minWaiters, long timeout, TimeUnit unit) throws InterruptedException {
        Objects.requireNonNull(unit, "unit");
        long deadlineNanos = System.nanoTime() + unit.toNanos(Math.max(0L, timeout));
        synchronized (inFlightWaiterMonitor) {
            while (inFlightWaiters < minWaiters) {
                long remainingNanos = deadlineNanos - System.nanoTime();
                if (remainingNanos <= 0L) {
                    return false;
                }
                long millis = TimeUnit.NANOSECONDS.toMillis(remainingNanos);
                int nanos = (int) (remainingNanos - TimeUnit.MILLISECONDS.toNanos(millis));
                inFlightWaiterMonitor.wait(millis, nanos);
            }
            return true;
        }
    }

    /**
     * Get or create an active plugin lease for the given integration.
     *
     * @param integration authentication integration
     * @return active lease keeping the plugin open until closed
     * @throws AuthenticationException if plugin creation fails
     */
    public PluginLease getPluginLease(AuthenticationIntegration integration) throws AuthenticationException {
        Objects.requireNonNull(integration, "integration");
        while (true) {
            PluginLease lease = acquireOrCreatePluginLease(integration, DIRECT_GENERATION_TOKEN, null);
            if (lease != null) {
                return lease;
            }
        }
    }

    /**
     * Get or create plugin instance for the given integration without holding cache locks across lifecycle callbacks.
     *
     * @param integration authentication integration
     * @return plugin instance
     * @throws AuthenticationException if plugin creation fails
     */
    public AuthenticationPlugin getPlugin(AuthenticationIntegration integration) throws AuthenticationException {
        try (PluginLease active = getPluginLease(integration)) {
            return active.getPlugin();
        }
    }

    /**
     * Create and initialize a plugin instance without caching it.
     *
     * @param integration authentication integration
     * @return initialized plugin instance
     * @throws AuthenticationException if plugin creation fails
     */
    public AuthenticationPlugin createPlugin(AuthenticationIntegration integration) throws AuthenticationException {
        Objects.requireNonNull(integration, "integration");
        return createAndInit(integration);
    }

    /**
     * Install a prepared plugin instance into the cache, retiring any replaced instance asynchronously.
     *
     * @param integration authentication integration
     * @param plugin initialized plugin instance
     */
    public void installPlugin(AuthenticationIntegration integration, AuthenticationPlugin plugin) {
        Objects.requireNonNull(integration, "integration");
        Objects.requireNonNull(plugin, "plugin");
        ManagedPlugin replacement = new ManagedPlugin(integration, plugin, this);
        ManagedPlugin previous;
        synchronized (pluginByIntegration) {
            previous = pluginByIntegration.put(integration.getName(), replacement);
        }
        if (previous != null && previous.plugin != plugin) {
            previous.retire();
        }
    }

    private AuthenticationPlugin createAndInit(AuthenticationIntegration integration) throws AuthenticationException {
        ensureRetirementCapacity(integration.getName());
        AuthenticationPluginFactory factory = factories.get(integration.getType());
        if (factory == null) {
            throw new AuthenticationException(
                    "No AuthenticationPluginFactory found for plugin: " + integration.getType());
        }
        AuthenticationPlugin plugin = factory.create();
        if (plugin == null) {
            throw new AuthenticationException(
                    "AuthenticationPluginFactory returned null for plugin: " + integration.getType());
        }
        plugin.validate(integration);
        plugin.initialize(integration);
        return plugin;
    }

    private static int validatePositive(int value, String name) {
        if (value <= 0) {
            throw new IllegalArgumentException(name + " must be positive");
        }
        return value;
    }

    private void ensureRetirementCapacity(String integrationName) throws AuthenticationException {
        synchronized (retirementMonitor) {
            PerIntegrationCloseQueue queue = closeQueues.get(integrationName);
            int integrationRetiring = queue == null ? 0 : queue.retiringCount;
            if (integrationRetiring >= maxRetiringPerIntegration) {
                throw new AuthenticationException(
                        "Too many retiring plugin instances for integration '" + integrationName + "' ("
                                + integrationRetiring + "/" + maxRetiringPerIntegration + ")",
                        AuthenticationFailureType.SOURCE_UNAVAILABLE);
            }
            if (totalRetiringCount >= maxTotalRetiring) {
                throw new AuthenticationException(
                        "Too many retiring plugin instances across integrations ("
                                + totalRetiringCount + "/" + maxTotalRetiring + ")",
                        AuthenticationFailureType.SOURCE_UNAVAILABLE);
            }
        }
    }

    /**
     * Refresh plugin instance for one integration by retiring existing cache entry and recreating outside locks.
     *
     * @param integration authentication integration
     * @throws AuthenticationException if plugin creation fails
     */
    public void reloadPlugin(AuthenticationIntegration integration) throws AuthenticationException {
        Objects.requireNonNull(integration, "integration");
        removePlugin(integration.getName());
        AuthenticationPlugin plugin = createAndInit(integration);
        installPlugin(integration, plugin);
    }

    /**
     * Retire a cached plugin only if its runtime config does not match {@code expected}.
     *
     * @param expected integration carrying expected runtime type and properties
     * @return true if an existing cached plugin matched {@code expected} and was preserved; false otherwise
     */
    public boolean retirePluginIfConfigMismatch(AuthenticationIntegration expected) {
        Objects.requireNonNull(expected, "expected");
        ManagedPlugin mismatched;
        synchronized (pluginByIntegration) {
            ManagedPlugin cached = pluginByIntegration.get(expected.getName());
            if (cached == null) {
                return false;
            }
            if (cached.matchesConfig(expected)) {
                return true;
            }
            mismatched = pluginByIntegration.remove(expected.getName());
        }
        if (mismatched != null) {
            mismatched.retire();
        }
        return false;
    }

    /**
     * Remove plugin instance from cache and retire it asynchronously once active leases complete.
     *
     * @param integrationName integration name
     */
    public void removePlugin(String integrationName) {
        if (integrationName == null) {
            return;
        }
        ManagedPlugin removed;
        synchronized (pluginByIntegration) {
            removed = pluginByIntegration.remove(integrationName);
        }
        if (removed != null) {
            removed.retire();
        }
    }

    private void recordRetirement(String integrationName) {
        synchronized (retirementMonitor) {
            PerIntegrationCloseQueue queue = closeQueues.computeIfAbsent(
                    integrationName, k -> new PerIntegrationCloseQueue());
            queue.retiringCount++;
            totalRetiringCount++;
        }
    }

    private void enqueueRetiredClose(String integrationName, AuthenticationPlugin plugin) {
        PerIntegrationCloseQueue queue;
        boolean shouldSubmit = false;
        synchronized (retirementMonitor) {
            queue = closeQueues.computeIfAbsent(integrationName, k -> new PerIntegrationCloseQueue());
            queue.pending.addLast(plugin);
            pendingClosures++;
            if (!queue.running) {
                queue.running = true;
                shouldSubmit = true;
            }
        }
        if (shouldSubmit) {
            submitDrainTask(integrationName, queue);
        }
    }

    private void cleanupQueueIfIdleLocked(String integrationName, PerIntegrationCloseQueue queue) {
        if (!queue.running && queue.pending.isEmpty() && queue.retiringCount == 0) {
            closeQueues.remove(integrationName, queue);
        }
    }

    private void onClosureFinished(String integrationName, PerIntegrationCloseQueue queue) {
        synchronized (retirementMonitor) {
            queue.retiringCount = Math.max(0, queue.retiringCount - 1);
            totalRetiringCount = Math.max(0, totalRetiringCount - 1);
            pendingClosures = Math.max(0, pendingClosures - 1);
            if (pendingClosures == 0) {
                retirementMonitor.notifyAll();
            }
        }
    }

    private void submitDrainTask(String integrationName, PerIntegrationCloseQueue queue) {
        try {
            retirementExecutor.execute(() -> drainCloseQueue(integrationName, queue));
        } catch (Throwable t) {
            synchronized (retirementMonitor) {
                int dropped = queue.pending.size();
                queue.pending.clear();
                queue.running = false;
                queue.retiringCount = Math.max(0, queue.retiringCount - dropped);
                totalRetiringCount = Math.max(0, totalRetiringCount - dropped);
                pendingClosures = Math.max(0, pendingClosures - dropped);
                cleanupQueueIfIdleLocked(integrationName, queue);
                if (pendingClosures == 0) {
                    retirementMonitor.notifyAll();
                }
            }
            LOG.warn("Failed to schedule async close for integration '{}': {}",
                    integrationName, t.toString(), t);
            if (t instanceof Error) {
                throw (Error) t;
            }
        }
    }

    private void drainCloseQueue(String integrationName, PerIntegrationCloseQueue queue) {
        boolean exitedNormally = false;
        try {
            while (true) {
                AuthenticationPlugin next;
                synchronized (retirementMonitor) {
                    next = queue.pending.pollFirst();
                    if (next == null) {
                        queue.running = false;
                        cleanupQueueIfIdleLocked(integrationName, queue);
                        exitedNormally = true;
                        return;
                    }
                }
                try {
                    closePluginSafely(integrationName, next);
                } catch (Throwable t) {
                    LOG.warn("Authentication plugin close aborted for integration '{}': {}",
                            integrationName, t.toString(), t);
                    throw t;
                } finally {
                    onClosureFinished(integrationName, queue);
                }
            }
        } finally {
            if (!exitedNormally) {
                boolean shouldReschedule = false;
                synchronized (retirementMonitor) {
                    if (!queue.pending.isEmpty()) {
                        shouldReschedule = true;
                    } else {
                        queue.running = false;
                        cleanupQueueIfIdleLocked(integrationName, queue);
                    }
                }
                if (shouldReschedule) {
                    submitDrainTask(integrationName, queue);
                }
            }
        }
    }

    /**
     * Wait until all scheduled asynchronous plugin closures complete (primarily for tests).
     *
     * @param timeout maximum duration to wait
     * @param unit time unit for {@code timeout}
     * @return true if all pending closures completed within the timeout
     * @throws InterruptedException if interrupted while waiting
     */
    public boolean awaitPendingClosures(long timeout, TimeUnit unit) throws InterruptedException {
        Objects.requireNonNull(unit, "unit");
        long deadlineNanos = System.nanoTime() + unit.toNanos(Math.max(0L, timeout));
        synchronized (retirementMonitor) {
            while (pendingClosures > 0) {
                long remainingNanos = deadlineNanos - System.nanoTime();
                if (remainingNanos <= 0L) {
                    return false;
                }
                long millis = TimeUnit.NANOSECONDS.toMillis(remainingNanos);
                int nanos = (int) (remainingNanos - TimeUnit.MILLISECONDS.toNanos(millis));
                retirementMonitor.wait(millis, nanos);
            }
            return true;
        }
    }

    /**
     * Close a plugin instance safely, logging any runtime exception rather than propagating it.
     *
     * @param integrationName integration name for diagnostic logging
     * @param plugin plugin instance to close (maybe null)
     */
    public static void closePluginSafely(String integrationName, AuthenticationPlugin plugin) {
        if (plugin == null) {
            return;
        }
        try {
            plugin.close();
        } catch (RuntimeException e) {
            LOG.warn("Failed to close authentication plugin for integration '{}': {}",
                    integrationName, e.getMessage(), e);
        }
    }

    /**
     * Close every plugin in {@code plugins} individually, isolating runtime exceptions per instance.
     *
     * @param plugins map of integration name to plugin instance
     */
    public static void closePluginsSafely(Map<String, AuthenticationPlugin> plugins) {
        if (plugins == null || plugins.isEmpty()) {
            return;
        }
        for (Map.Entry<String, AuthenticationPlugin> entry : plugins.entrySet()) {
            closePluginSafely(entry.getKey(), entry.getValue());
        }
    }

    /**
     * Get all registered plugin names.
     *
     * @return list of plugin names
     */
    public List<String> getRegisteredPluginNames() {
        return new ArrayList<>(factories.keySet());
    }

    /**
     * Get number of cached plugin instances.
     *
     * @return count of cached plugins
     */
    public int getCachedPluginCount() {
        return pluginByIntegration.size();
    }

    /**
     * Clear all cached plugins and retire each asynchronously once active leases complete.
     */
    public void clearCache() {
        List<ManagedPlugin> detached;
        synchronized (pluginByIntegration) {
            detached = new ArrayList<>(pluginByIntegration.values());
            pluginByIntegration.clear();
        }
        for (ManagedPlugin managed : detached) {
            managed.retire();
        }
    }

    /**
     * Callback run while publishing a freshly initialized plugin into the cache.
     */
    @FunctionalInterface
    public interface PublicationGuard {
        boolean runIfCurrent(Runnable publishAction);
    }

    /**
     * Reference-counted lease keeping a cached plugin open until all active users finish.
     */
    public static final class PluginLease implements AutoCloseable {
        private final ManagedPlugin managed;
        private final AuthenticationPlugin directPlugin;
        private final AtomicBoolean released = new AtomicBoolean(false);

        private PluginLease(ManagedPlugin managed) {
            this.managed = managed;
            this.directPlugin = null;
        }

        private PluginLease(AuthenticationPlugin directPlugin) {
            this.managed = null;
            this.directPlugin = Objects.requireNonNull(directPlugin, "directPlugin");
        }

        static PluginLease unmanagedForTest(AuthenticationPlugin plugin) {
            return new PluginLease(plugin);
        }

        public AuthenticationPlugin getPlugin() {
            return managed != null ? managed.plugin : directPlugin;
        }

        @Override
        public void close() {
            if (released.compareAndSet(false, true) && managed != null) {
                managed.releaseLease();
            }
        }
    }

    private static final class PublishOutcome {
        private ManagedPlugin active;
        private PluginLease winnerLease;
        private ManagedPlugin displaced;
    }

    private static final class InFlightKey {
        private final String integrationName;
        private final String type;
        private final Map<String, String> properties;
        private final Object generationToken;

        private InFlightKey(AuthenticationIntegration integration, Object generationToken) {
            this.integrationName = integration.getName();
            this.type = integration.getType();
            this.properties = integration.getProperties();
            this.generationToken = generationToken;
        }

        @Override
        public boolean equals(Object obj) {
            if (this == obj) {
                return true;
            }
            if (!(obj instanceof InFlightKey)) {
                return false;
            }
            InFlightKey other = (InFlightKey) obj;
            return Objects.equals(integrationName, other.integrationName)
                    && Objects.equals(type, other.type)
                    && Objects.equals(properties, other.properties)
                    && Objects.equals(generationToken, other.generationToken);
        }

        @Override
        public int hashCode() {
            return Objects.hash(integrationName, type, properties, generationToken);
        }
    }

    private static final class PerIntegrationCloseQueue {
        private final Deque<AuthenticationPlugin> pending = new ArrayDeque<>();
        private boolean running = false;
        private int retiringCount = 0;
    }

    private static final class ManagedPlugin {
        private final String integrationName;
        private final String type;
        private final Map<String, String> properties;
        private final AuthenticationPlugin plugin;
        private final AuthenticationPluginManager owner;
        private final AtomicInteger refCount = new AtomicInteger(1);
        private final AtomicBoolean retired = new AtomicBoolean(false);

        private ManagedPlugin(AuthenticationIntegration integration, AuthenticationPlugin plugin,
                AuthenticationPluginManager owner) {
            this.integrationName = integration.getName();
            this.type = integration.getType();
            this.properties = integration.getProperties();
            this.plugin = Objects.requireNonNull(plugin, "plugin");
            this.owner = owner;
        }

        private boolean matchesConfig(AuthenticationIntegration integration) {
            return Objects.equals(type, integration.getType())
                    && Objects.equals(properties, integration.getProperties());
        }

        private PluginLease tryAcquireLease() {
            while (!retired.get()) {
                int current = refCount.get();
                if (current <= 0) {
                    return null;
                }
                if (refCount.compareAndSet(current, current + 1)) {
                    return new PluginLease(this);
                }
            }
            return null;
        }

        private void releaseLease() {
            if (refCount.decrementAndGet() == 0) {
                owner.enqueueRetiredClose(integrationName, plugin);
            }
        }

        private void retire() {
            if (retired.compareAndSet(false, true)) {
                owner.recordRetirement(integrationName);
                if (refCount.decrementAndGet() == 0) {
                    owner.enqueueRetiredClose(integrationName, plugin);
                }
            }
        }
    }
}
