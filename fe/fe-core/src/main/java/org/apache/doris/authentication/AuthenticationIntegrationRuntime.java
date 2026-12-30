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

import org.apache.doris.authentication.AuthenticationTransportPolicy.SecureTransportRequiredException;
import org.apache.doris.authentication.handler.AuthenticationOutcome;
import org.apache.doris.authentication.handler.AuthenticationPluginManager;
import org.apache.doris.authentication.rolemapping.DefinitionBackedRoleMappingEvaluator;
import org.apache.doris.authentication.rolemapping.RoleMappingDefinition;
import org.apache.doris.authentication.rolemapping.RoleMappingEvaluator;
import org.apache.doris.authentication.spi.AuthenticationPlugin;
import org.apache.doris.catalog.Env;
import org.apache.doris.common.Config;
import org.apache.doris.common.ThreadPoolManager;
import org.apache.doris.common.util.ClassLoaderUtils;

import com.google.common.base.Strings;
import com.google.common.collect.ConcurrentHashMultiset;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.Closeable;
import java.io.IOException;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Runtime manager for AUTHENTICATION INTEGRATION.
 *
 * <p>Runtime state is intentionally lazier than metadata state:
 * <ul>
 *   <li>CREATE/ALTER only update metadata and mark runtime state dirty when needed.</li>
 *   <li>The next authentication request reloads the plugin from the latest metadata before authenticating.</li>
 *   <li>Replay/restart only clear caches and states; plugin instances are recreated on first real use.</li>
 * </ul>
 */
public class AuthenticationIntegrationRuntime {
    private static final Logger LOG = LogManager.getLogger(AuthenticationIntegrationRuntime.class);

    // Limit churn at initialization, never at eviction. A replay batch must always be able to
    // retire every already-warm entry, even when both cleanup workers are busy.
    private static final int MAX_RETIRING_PER_NAME = 8;
    private static final int MAX_RETIRING_NAMES = 1024;
    private final ConcurrentHashMultiset<String> retiring = ConcurrentHashMultiset.create();

    // A slow provider must not run close() on the journal thread or under the metadata lock.
    private static final Executor CLEANUP = ThreadPoolManager.newDaemonFixedThreadPool(
            2, Integer.MAX_VALUE, "auth-integration-cleanup", true);

    // Each entry owns one configuration generation. Removing it also removes its status, even
    // when a login is still initializing the old generation. Only logins wait for initialization.
    private final class PluginEntry {
        private final String name;
        private final AtomicInteger references = new AtomicInteger(1); // cache ownership
        private volatile AuthenticationPlugin plugin;
        private volatile String brokenReason;

        private PluginEntry(String name) {
            this.name = name;
        }

        private synchronized void initialize(AuthenticationIntegration integration) throws AuthenticationException {
            if (plugin == null) {
                try {
                    plugin = createPlugin(integration);
                    brokenReason = null;
                } catch (AuthenticationException e) {
                    brokenReason = Strings.nullToEmpty(e.getMessage());
                    throw e;
                }
            }
        }

        private void retire() {
            retiring.add(name);
            release();
        }

        private void release() {
            if (references.decrementAndGet() != 0) {
                return;
            }
            if (plugin == null) {
                retiring.remove(name);
            } else {
                CLEANUP.execute(() -> {
                    try {
                        plugin.close();
                    } catch (RuntimeException e) {
                        LOG.warn("Failed to close authentication plugin for '{}'", name, e);
                    } finally {
                        retiring.remove(name);
                    }
                });
            }
        }
    }

    private record ResolvedAuthenticationPlugin(AuthenticationIntegration integration, PluginEntry entry)
            implements AutoCloseable {
        @Override
        public void close() {
            entry.release();
        }
    }

    public enum RuntimeState {
        AVAILABLE,
        BROKEN
    }

    public static final class PreparedAuthenticationIntegration implements Closeable {
        private final AuthenticationIntegration integration;
        private final AuthenticationPlugin plugin;

        private PreparedAuthenticationIntegration(AuthenticationIntegration integration, AuthenticationPlugin plugin) {
            this.integration = Objects.requireNonNull(integration, "integration");
            this.plugin = Objects.requireNonNull(plugin, "plugin");
        }

        public AuthenticationIntegration getIntegration() {
            return integration;
        }

        public AuthenticationPlugin getPlugin() {
            return plugin;
        }

        @Override
        public void close() throws IOException {
            plugin.close();
        }
    }

    private final AuthenticationPluginManager pluginManager;
    private final RoleMappingEvaluator roleMappingEvaluator;
    private final Map<String, PluginEntry> entries = new ConcurrentHashMap<>();

    public AuthenticationIntegrationRuntime() {
        this(new AuthenticationPluginManager(), createDefaultRoleMappingEvaluator());
    }

    public AuthenticationIntegrationRuntime(AuthenticationPluginManager pluginManager) {
        this(pluginManager, createDefaultRoleMappingEvaluator());
    }

    AuthenticationIntegrationRuntime(AuthenticationPluginManager pluginManager,
            RoleMappingEvaluator roleMappingEvaluator) {
        this.pluginManager = Objects.requireNonNull(pluginManager, "pluginManager");
        this.roleMappingEvaluator = Objects.requireNonNull(roleMappingEvaluator, "roleMappingEvaluator");
    }

    public PreparedAuthenticationIntegration prepareAuthenticationIntegration(AuthenticationIntegrationMeta meta)
            throws AuthenticationException {
        AuthenticationIntegration integration = toIntegration(meta);
        return new PreparedAuthenticationIntegration(integration, createPlugin(integration));
    }

    private AuthenticationPlugin createPlugin(AuthenticationIntegration integration) throws AuthenticationException {
        if (retiring.count(integration.getName()) >= MAX_RETIRING_PER_NAME
                || retiring.elementSet().size() >= MAX_RETIRING_NAMES) {
            throw new AuthenticationException("Authentication plugin cleanup is still pending for "
                    + integration.getName(), AuthenticationFailureType.SOURCE_UNAVAILABLE);
        }
        ensurePluginFactoryLoaded(integration.getType());
        return pluginManager.createPlugin(integration);
    }

    public void activatePreparedAuthenticationIntegration(PreparedAuthenticationIntegration prepared) {
        entries.compute(prepared.getIntegration().getName(), (name, previous) -> {
            if (previous != null) {
                if (previous.plugin == prepared.getPlugin()) {
                    return previous;
                }
                previous.retire();
            }
            PluginEntry entry = new PluginEntry(name);
            entry.plugin = prepared.getPlugin();
            return entry;
        });
    }

    public void discardPreparedAuthenticationIntegration(PreparedAuthenticationIntegration prepared) {
        if (prepared == null) {
            return;
        }
        try {
            prepared.close();
        } catch (IOException ignored) {
            // AuthenticationPlugin.close() does not throw. This is only to satisfy Closeable.
        }
    }

    public void removeAuthenticationIntegration(String integrationName) {
        PluginEntry removed = entries.remove(integrationName);
        if (removed != null) {
            removed.retire();
        }
    }

    public void markAuthenticationIntegrationDirty(String integrationName) {
        removeAuthenticationIntegration(integrationName);
    }

    public void clearAuthenticationIntegrations() {
        entries.keySet().forEach(this::removeAuthenticationIntegration);
    }

    public AuthenticationOutcome authenticate(List<AuthenticationIntegrationMeta> chain, AuthenticationRequest request)
            throws AuthenticationException {
        return authenticate(chain, request, false);
    }

    public AuthenticationOutcome authenticate(List<AuthenticationIntegrationMeta> chain, AuthenticationRequest request,
            boolean secureTransport) throws AuthenticationException {
        Objects.requireNonNull(chain, "chain");
        Objects.requireNonNull(request, "request");
        if (chain.isEmpty()) {
            throw new AuthenticationException(
                    "authentication chain is empty",
                    AuthenticationFailureType.MISCONFIGURED);
        }

        AuthenticationOutcome lastOutcome = null;
        boolean anySupported = false;
        boolean secureTransportRequired = false;
        for (AuthenticationIntegrationMeta meta : chain) {
            try (ResolvedAuthenticationPlugin resolved = resolvePluginForAuthentication(meta)) {
                AuthenticationIntegration integration = resolved.integration;
                AuthenticationPlugin plugin = resolved.entry.plugin;
                if (!plugin.supports(request)) {
                    continue;
                }
                if (!secureTransport && AuthenticationTransportPolicy.requiresSecureTransport(integration.getType())) {
                    secureTransportRequired = true;
                    continue;
                }
                anySupported = true;

                try {
                    lastOutcome = toOutcome(integration, plugin.authenticate(request, integration));
                } catch (AuthenticationException e) {
                    lastOutcome = AuthenticationOutcome.of(integration, AuthenticationResult.failure(e));
                }
            } catch (AuthenticationException e) {
                lastOutcome = AuthenticationOutcome.of(toIntegration(meta), AuthenticationResult.failure(e));
            }
            if (!shouldContinueInChain(lastOutcome.getAuthResult())) {
                return lastOutcome;
            }
        }

        // A recorded transport refusal matters only after the eligible candidates are exhausted.
        if (secureTransportRequired) {
            throw new SecureTransportRequiredException();
        }
        if (lastOutcome != null) {
            return lastOutcome;
        }
        if (!anySupported) {
            throw new AuthenticationException(
                    "No authentication integration supports request for user: " + request.getUsername(),
                    AuthenticationFailureType.MISCONFIGURED);
        }
        throw new AuthenticationException(
                "Authentication failed for user: " + request.getUsername(),
                AuthenticationFailureType.ACCESS_DENIED);
    }

    public String normalizeBoundIdentity(AuthenticationIntegrationMeta meta, String rawIdentity)
            throws AuthenticationException {
        try (ResolvedAuthenticationPlugin resolved = resolvePluginForAuthentication(meta)) {
            AuthenticationPlugin plugin = resolved.entry.plugin;
            if (rawIdentity == null && plugin.requiresBoundIdentity()) {
                throw new AuthenticationException(
                        "Authentication integration " + meta.getName() + " requires AS identity",
                        AuthenticationFailureType.MISCONFIGURED);
            }
            String identity = plugin.normalizeBoundIdentity(rawIdentity);
            if (identity == null && plugin.requiresBoundIdentity()) {
                throw new AuthenticationException(
                        "Authentication integration " + meta.getName() + " requires AS identity",
                        AuthenticationFailureType.MISCONFIGURED);
            }
            return identity;
        }
    }

    public boolean requiresClearPassword(AuthenticationIntegrationMeta meta) throws AuthenticationException {
        try (ResolvedAuthenticationPlugin resolved = resolvePluginForAuthentication(meta)) {
            return resolved.entry.plugin.requiresClearPassword();
        }
    }

    public RuntimeState getRuntimeState(String integrationName) {
        PluginEntry entry = entries.get(integrationName);
        if (entry == null) {
            return null;
        }
        if (entry.plugin != null) {
            return RuntimeState.AVAILABLE;
        }
        return entry.brokenReason == null ? null : RuntimeState.BROKEN;
    }

    public String getBrokenReason(String integrationName) {
        PluginEntry entry = entries.get(integrationName);
        return entry == null ? null : entry.brokenReason;
    }

    private AuthenticationOutcome toOutcome(AuthenticationIntegration integration, AuthenticationResult result)
            throws AuthenticationException {
        Objects.requireNonNull(integration, "integration");
        Objects.requireNonNull(result, "result");
        if (!result.isSuccess()) {
            return AuthenticationOutcome.of(integration, result);
        }

        Principal principal = Objects.requireNonNull(result.getPrincipal(), "principal is required for success");
        Set<String> mappedRoles = roleMappingEvaluator.evaluate(integration, principal);
        if (mappedRoles.isEmpty()) {
            return AuthenticationOutcome.of(integration, result);
        }

        LinkedHashSet<String> grantedRoles = new LinkedHashSet<>(result.getGrantedRoles());
        grantedRoles.addAll(mappedRoles);
        OptionalLong credentialExpiresAtMillis = result.getCredentialExpiresAtMillis();
        AuthenticationResult mappedResult = credentialExpiresAtMillis.isPresent()
                ? AuthenticationResult.success(principal, grantedRoles, credentialExpiresAtMillis.getAsLong())
                : AuthenticationResult.success(principal, grantedRoles);
        return AuthenticationOutcome.of(integration, mappedResult);
    }

    private ResolvedAuthenticationPlugin resolvePluginForAuthentication(AuthenticationIntegrationMeta requestedMeta)
            throws AuthenticationException {
        Env env = Env.getCurrentEnv();
        AuthenticationIntegrationMgr mgr = env == null ? null : env.getAuthenticationIntegrationMgr();
        String name = requestedMeta.getName();
        while (true) {
            // Pair the metadata snapshot with its cache entry. Replay replaces both under the write lock.
            if (mgr != null) {
                mgr.readLock();
            }
            AuthenticationIntegrationMeta current;
            PluginEntry entry;
            try {
                current = mgr == null ? requestedMeta : mgr.getAuthenticationIntegration(name);
                if (current == null || !current.getType().equals(requestedMeta.getType())) {
                    throw new AuthenticationException("Authentication integration no longer available: " + name,
                            AuthenticationFailureType.MISCONFIGURED);
                }
                entry = entries.compute(name, (key, existing) -> {
                    PluginEntry selected = existing == null ? new PluginEntry(key) : existing;
                    selected.references.incrementAndGet();
                    return selected;
                });
            } finally {
                if (mgr != null) {
                    mgr.readUnlock();
                }
            }

            boolean acquired = false;
            try {
                AuthenticationIntegration integration = toIntegration(current);
                entry.initialize(integration);
                if (entries.get(name) == entry) {
                    acquired = true;
                    return new ResolvedAuthenticationPlugin(integration, entry);
                }
            } catch (AuthenticationException e) {
                if (entries.get(name) == entry) {
                    LOG.warn("Authentication integration '{}' is broken: {}", name, e.getMessage(), e);
                    throw e;
                }
            } finally {
                if (!acquired) {
                    entry.release();
                }
            }
        }
    }

    private void ensurePluginFactoryLoaded(String pluginType) throws AuthenticationException {
        if (pluginManager.hasFactory(pluginType)) {
            return;
        }

        try {
            pluginManager.loadAll(
                    ClassLoaderUtils.parsePluginRootDirectories(Config.authentication_plugins_dir),
                    getClass().getClassLoader());
        } catch (AuthenticationException e) {
            throw new AuthenticationException(
                    "Failed to load authentication plugins for type '" + pluginType + "': " + e.getMessage(),
                    e,
                    AuthenticationFailureType.MISCONFIGURED);
        }

        if (!pluginManager.hasFactory(pluginType)) {
            // The hint is what turns "not installed" into "installed but refused, and here is why" — a
            // plugin refused on its declared API version never reaches factories, and the load itself does
            // not throw as long as some other plugin directory loaded.
            throw new AuthenticationException(
                    "No authentication plugin factory found for type: " + pluginType
                            + pluginManager.apiVersionRejectionHint(),
                    AuthenticationFailureType.MISCONFIGURED);
        }
    }

    private static boolean shouldContinueInChain(AuthenticationResult result) {
        if (!result.isFailure()) {
            return false;
        }
        AuthenticationException exception = result.getException();
        return exception != null && exception.getFailureType().shouldContinueInChain();
    }

    private static RoleMappingEvaluator createDefaultRoleMappingEvaluator() {
        return new DefinitionBackedRoleMappingEvaluator(AuthenticationIntegrationRuntime::resolveRoleMappingDefinition);
    }

    private static RoleMappingDefinition resolveRoleMappingDefinition(String integrationName) {
        Env env = Env.getCurrentEnv();
        if (env == null || env.getRoleMappingMgr() == null) {
            return null;
        }
        RoleMappingMeta meta = env.getRoleMappingMgr().getRoleMappingByIntegration(integrationName);
        return meta == null ? null : meta.toDefinition();
    }

    private static AuthenticationIntegration toIntegration(AuthenticationIntegrationMeta meta) {
        return AuthenticationIntegration.builder()
                .name(meta.getName())
                .type(meta.getType())
                .properties(meta.getProperties())
                .comment(meta.getComment())
                .build();
    }
}
