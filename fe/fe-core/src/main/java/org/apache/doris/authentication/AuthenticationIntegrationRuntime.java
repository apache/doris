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
import org.apache.doris.common.util.ClassLoaderUtils;

import com.google.common.base.Strings;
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

    private static final class ResolvedAuthenticationPlugin {
        private final AuthenticationIntegration integration;
        private final AuthenticationPlugin plugin;

        private ResolvedAuthenticationPlugin(AuthenticationIntegration integration, AuthenticationPlugin plugin) {
            this.integration = integration;
            this.plugin = plugin;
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
    private final Map<String, RuntimeState> runtimeStates = new ConcurrentHashMap<>();
    private final Map<String, String> brokenReasons = new ConcurrentHashMap<>();
    private final Set<String> dirtyIntegrations = ConcurrentHashMap.newKeySet();
    // Lock ordering: AuthenticationIntegrationMgr.lock -> cacheStateLock
    // -> AuthenticationPluginManager.pluginByIntegration. Never call AuthenticationIntegrationMgr under cacheStateLock,
    // and never invoke plugin lifecycle callbacks (validate, initialize, close) under cacheStateLock.
    private final Object cacheStateLock = new Object();
    private volatile long invalidationGeneration = 0L;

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
        ensurePluginFactoryLoaded(integration.getType());
        AuthenticationPlugin plugin = pluginManager.createPlugin(integration);
        return new PreparedAuthenticationIntegration(integration, plugin);
    }

    public void activatePreparedAuthenticationIntegration(PreparedAuthenticationIntegration prepared) {
        String integrationName = prepared.getIntegration().getName();
        AuthenticationPlugin displaced;
        synchronized (cacheStateLock) {
            invalidationGeneration++;
            AuthenticationPluginManager.CacheInstallResult installResult =
                    pluginManager.installPluginIfMatchOrReplace(
                            prepared.getIntegration(), prepared.getPlugin(), true);
            displaced = installResult != null ? installResult.getPluginToClose() : null;
            runtimeStates.put(integrationName, RuntimeState.AVAILABLE);
            brokenReasons.remove(integrationName);
            dirtyIntegrations.remove(integrationName);
        }
        AuthenticationPluginManager.closePluginSafely(integrationName, displaced);
    }

    public void discardPreparedAuthenticationIntegration(PreparedAuthenticationIntegration prepared) {
        if (prepared == null) {
            return;
        }
        try {
            prepared.close();
        } catch (IOException | RuntimeException e) {
            LOG.warn("Failed to close discarded authentication plugin for integration '{}': {}",
                    prepared.getIntegration().getName(), e.getMessage(), e);
        }
    }

    public void removeAuthenticationIntegration(String integrationName) {
        AuthenticationPlugin detached;
        synchronized (cacheStateLock) {
            invalidationGeneration++;
            detached = pluginManager.detachPlugin(integrationName);
            runtimeStates.remove(integrationName);
            brokenReasons.remove(integrationName);
            dirtyIntegrations.remove(integrationName);
        }
        AuthenticationPluginManager.closePluginSafely(integrationName, detached);
    }

    public void markAuthenticationIntegrationDirty(String integrationName) {
        synchronized (cacheStateLock) {
            invalidationGeneration++;
            dirtyIntegrations.add(integrationName);
            runtimeStates.remove(integrationName);
            brokenReasons.remove(integrationName);
        }
    }

    public void replayUpsertAuthenticationIntegration(AuthenticationIntegrationMeta meta) {
        AuthenticationIntegration integration = toIntegration(meta);
        String integrationName = meta.getName();
        AuthenticationPlugin detached = null;
        synchronized (cacheStateLock) {
            invalidationGeneration++;
            boolean wasDirty = dirtyIntegrations.remove(integrationName);
            if (wasDirty) {
                detached = pluginManager.detachPlugin(integrationName);
                runtimeStates.remove(integrationName);
                brokenReasons.remove(integrationName);
            } else {
                AuthenticationPluginManager.EvictionResult eviction =
                        pluginManager.detachPluginIfConfigMismatch(integration);
                if (eviction != null && eviction.isPreservedMatching()) {
                    // A concurrent login already initialized this plugin from the newly replayed metadata.
                    runtimeStates.put(integrationName, RuntimeState.AVAILABLE);
                    brokenReasons.remove(integrationName);
                } else {
                    detached = eviction != null ? eviction.getDetachedPlugin() : null;
                    runtimeStates.remove(integrationName);
                    brokenReasons.remove(integrationName);
                }
            }
        }
        AuthenticationPluginManager.closePluginSafely(integrationName, detached);
    }

    /**
     * Clear all cached authentication integration plugins and runtime states so they reload lazily.
     */
    public void rebuildAuthenticationIntegrations() {
        Map<String, AuthenticationPlugin> detached;
        synchronized (cacheStateLock) {
            invalidationGeneration++;
            detached = pluginManager.detachAllPlugins();
            runtimeStates.clear();
            brokenReasons.clear();
            dirtyIntegrations.clear();
        }
        AuthenticationPluginManager.closePluginsSafely(detached);
    }

    public void rebuildAuthenticationIntegrations(Map<String, AuthenticationIntegrationMeta> snapshot) {
        rebuildAuthenticationIntegrations();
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

        AuthenticationOutcome lastFailure = null;
        boolean anySupported = false;
        boolean secureTransportRequired = false;
        for (AuthenticationIntegrationMeta meta : chain) {
            ResolvedAuthenticationPlugin resolved;
            try {
                resolved = resolvePluginForAuthentication(meta, true);
            } catch (AuthenticationException e) {
                AuthenticationIntegrationMeta latestMeta = resolveCurrentAuthenticationIntegration(meta);
                AuthenticationIntegration currentIntegration = toIntegration(latestMeta != null ? latestMeta : meta);
                AuthenticationResult result = AuthenticationResult.failure(e);
                AuthenticationOutcome outcome = AuthenticationOutcome.of(currentIntegration, result);
                lastFailure = outcome;
                if (!shouldContinueInChain(result)) {
                    return outcome;
                }
                continue;
            }
            AuthenticationIntegration integration = resolved.integration;
            AuthenticationPlugin plugin = resolved.plugin;
            if (!plugin.supports(request)) {
                continue;
            }
            if (!secureTransport && AuthenticationTransportPolicy.requiresSecureTransport(integration.getType())) {
                secureTransportRequired = true;
                continue;
            }
            anySupported = true;

            AuthenticationOutcome outcome;
            try {
                outcome = toOutcome(integration, plugin.authenticate(request, integration));
            } catch (AuthenticationException e) {
                outcome = AuthenticationOutcome.of(integration, AuthenticationResult.failure(e));
            }
            if (!outcome.isFailure()) {
                return outcome;
            }
            lastFailure = outcome;
            if (!shouldContinueInChain(outcome.getAuthResult())) {
                return outcome;
            }
        }

        // A recorded transport refusal matters only after the eligible candidates are exhausted.
        if (secureTransportRequired) {
            throw new SecureTransportRequiredException();
        }
        if (lastFailure != null) {
            return lastFailure;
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
        AuthenticationPlugin plugin = resolvePluginForAuthentication(meta).plugin;
        if (rawIdentity == null && plugin.requiresBoundIdentity()) {
            throw new AuthenticationException("Authentication integration " + meta.getName() + " requires AS identity",
                    AuthenticationFailureType.MISCONFIGURED);
        }
        String identity = plugin.normalizeBoundIdentity(rawIdentity);
        if (identity == null && plugin.requiresBoundIdentity()) {
            throw new AuthenticationException("Authentication integration " + meta.getName() + " requires AS identity",
                    AuthenticationFailureType.MISCONFIGURED);
        }
        return identity;
    }

    public boolean requiresClearPassword(AuthenticationIntegrationMeta meta) throws AuthenticationException {
        return resolvePluginForAuthentication(meta).plugin.requiresClearPassword();
    }

    public RuntimeState getRuntimeState(String integrationName) {
        return runtimeStates.get(integrationName);
    }

    public String getBrokenReason(String integrationName) {
        return brokenReasons.get(integrationName);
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
        return resolvePluginForAuthentication(requestedMeta, false);
    }

    private ResolvedAuthenticationPlugin resolvePluginForAuthentication(
            AuthenticationIntegrationMeta requestedMeta, boolean markBrokenOnFailure)
            throws AuthenticationException {
        while (true) {
            long observedGeneration = invalidationGeneration;
            AuthenticationIntegrationMeta currentMeta = resolveCurrentAuthenticationIntegration(requestedMeta);
            if (currentMeta == null) {
                throw new AuthenticationException(
                        "Authentication integration does not exist: " + requestedMeta.getName(),
                        AuthenticationFailureType.MISCONFIGURED);
            }
            String integrationName = currentMeta.getName();
            AuthenticationIntegration integration = toIntegration(currentMeta);
            try {
                ensurePluginFactoryLoaded(integration.getType());
            } catch (AuthenticationException e) {
                if (markBrokenIfCurrentOrStale(integrationName, e, observedGeneration, markBrokenOnFailure)) {
                    continue;
                }
                throw e;
            }
            if (invalidationGeneration != observedGeneration) {
                continue;
            }

            if (!dirtyIntegrations.contains(integrationName)) {
                AuthenticationPlugin cached = pluginManager.getCachedPlugin(integration);
                if (cached != null) {
                    if (runtimeStates.get(integrationName) == RuntimeState.AVAILABLE) {
                        if (invalidationGeneration != observedGeneration
                                || dirtyIntegrations.contains(integrationName)) {
                            continue;
                        }
                        return new ResolvedAuthenticationPlugin(integration, cached);
                    }
                    synchronized (cacheStateLock) {
                        if (invalidationGeneration != observedGeneration
                                || dirtyIntegrations.contains(integrationName)) {
                            continue;
                        }
                        AuthenticationPlugin verifiedCached = pluginManager.getCachedPlugin(integration);
                        if (verifiedCached != null) {
                            runtimeStates.put(integrationName, RuntimeState.AVAILABLE);
                            brokenReasons.remove(integrationName);
                            return new ResolvedAuthenticationPlugin(integration, verifiedCached);
                        }
                    }
                }
            }

            AuthenticationPlugin candidate;
            try {
                candidate = pluginManager.createPlugin(integration);
            } catch (AuthenticationException e) {
                if (markBrokenIfCurrentOrStale(integrationName, e, observedGeneration, markBrokenOnFailure)) {
                    continue;
                }
                throw e;
            }

            if (candidate == null) {
                // Fallback for mock AuthenticationPluginManager instances that only stub getPlugin().
                AuthenticationPlugin fallbackPlugin;
                try {
                    fallbackPlugin = pluginManager.getPlugin(integration);
                } catch (AuthenticationException e) {
                    if (markBrokenIfCurrentOrStale(integrationName, e, observedGeneration, markBrokenOnFailure)) {
                        continue;
                    }
                    throw e;
                }
                if (fallbackPlugin == null) {
                    AuthenticationException missingPlugin = new AuthenticationException(
                            "AuthenticationPluginManager returned null plugin for integration: " + integrationName,
                            AuthenticationFailureType.MISCONFIGURED);
                    if (markBrokenIfCurrentOrStale(
                            integrationName, missingPlugin, observedGeneration, markBrokenOnFailure)) {
                        continue;
                    }
                    throw missingPlugin;
                }
                synchronized (cacheStateLock) {
                    if (invalidationGeneration != observedGeneration) {
                        continue;
                    }
                    dirtyIntegrations.remove(integrationName);
                    runtimeStates.put(integrationName, RuntimeState.AVAILABLE);
                    brokenReasons.remove(integrationName);
                    return new ResolvedAuthenticationPlugin(integration, fallbackPlugin);
                }
            }

            AuthenticationPlugin activePlugin = null;
            AuthenticationPlugin pluginToClose;
            boolean staleGeneration = false;
            synchronized (cacheStateLock) {
                if (invalidationGeneration != observedGeneration) {
                    staleGeneration = true;
                    pluginToClose = candidate;
                } else {
                    boolean forceReplace = dirtyIntegrations.remove(integrationName);
                    AuthenticationPluginManager.CacheInstallResult installResult =
                            pluginManager.installPluginIfMatchOrReplace(integration, candidate, forceReplace);
                    activePlugin = installResult != null ? installResult.getActivePlugin() : candidate;
                    pluginToClose = installResult != null ? installResult.getPluginToClose() : null;
                    runtimeStates.put(integrationName, RuntimeState.AVAILABLE);
                    brokenReasons.remove(integrationName);
                }
            }
            AuthenticationPluginManager.closePluginSafely(integrationName, pluginToClose);
            if (staleGeneration) {
                continue;
            }
            return new ResolvedAuthenticationPlugin(integration, activePlugin);
        }
    }

    private AuthenticationIntegrationMeta resolveCurrentAuthenticationIntegration(AuthenticationIntegrationMeta meta) {
        Env env = Env.getCurrentEnv();
        if (env == null || env.getAuthenticationIntegrationMgr() == null) {
            return meta;
        }
        return env.getAuthenticationIntegrationMgr().getAuthenticationIntegration(meta.getName());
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

    private boolean markBrokenIfCurrentOrStale(String integrationName, AuthenticationException exception,
            long observedGeneration, boolean markBrokenOnFailure) {
        synchronized (cacheStateLock) {
            if (invalidationGeneration != observedGeneration) {
                return true;
            }
            if (markBrokenOnFailure) {
                markBroken(integrationName, exception);
            }
            return false;
        }
    }

    private void markBroken(String integrationName, AuthenticationException exception) {
        runtimeStates.put(integrationName, RuntimeState.BROKEN);
        brokenReasons.put(integrationName, Strings.nullToEmpty(exception.getMessage()));
        LOG.warn("Authentication integration '{}' is broken: {}", integrationName, exception.getMessage(), exception);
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
