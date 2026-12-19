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

import org.apache.doris.authentication.AuthenticationIntegration;

import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Registry for AuthenticationIntegration instances.
 *
 * <p>Manages:
 * <ul>
 *   <li>Registered integrations by name</li>
 *   <li>Authentication chain (ordered list of integrations)</li>
 *   <li>Default fallback integration (usually password)</li>
 * </ul>
 */
public class IntegrationRegistry {

    private final Object revisionLock = new Object();
    private final Map<String, AuthenticationIntegration> integrations = new ConcurrentHashMap<>();
    private final List<AuthenticationIntegration> chain = new CopyOnWriteArrayList<>();
    private final Map<String, Object> revisionTokens = new ConcurrentHashMap<>();
    private volatile AuthenticationIntegration defaultIntegration;

    /**
     * Register an integration.
     *
     * @param integration the integration to register
     */
    public void register(AuthenticationIntegration integration) {
        if (integration == null) {
            return;
        }
        String name = integration.getName();
        synchronized (revisionLock) {
            AuthenticationIntegration before = findCurrentLocked(name);
            integrations.put(name, integration);
            AuthenticationIntegration after = findCurrentLocked(name);
            updateRevisionTokenLocked(name, before, after);
        }
    }

    /**
     * Unregister an integration by name.
     *
     * @param name the integration name
     */
    public void unregister(String name) {
        if (name == null) {
            return;
        }
        synchronized (revisionLock) {
            AuthenticationIntegration before = findCurrentLocked(name);
            integrations.remove(name);
            chain.removeIf(i -> i.getName().equals(name));
            if (defaultIntegration != null && defaultIntegration.getName().equals(name)) {
                defaultIntegration = null;
            }
            AuthenticationIntegration after = findCurrentLocked(name);
            updateRevisionTokenLocked(name, before, after);
        }
    }

    /**
     * Get an integration by name.
     *
     * @param name the integration name
     * @return the integration, or empty if not found
     */
    public Optional<AuthenticationIntegration> get(String name) {
        return Optional.ofNullable(integrations.get(name));
    }

    /**
     * Get all registered integrations.
     *
     * @return map of name to integration
     */
    public Map<String, AuthenticationIntegration> getAll() {
        return Collections.unmodifiableMap(integrations);
    }

    /**
     * Get the authentication chain.
     *
     * @return list of integrations in the chain
     */
    public List<AuthenticationIntegration> getAuthenticationChain() {
        return Collections.unmodifiableList(chain);
    }

    /**
     * Set the authentication chain.
     *
     * @param chain the new chain of integrations
     */
    public void setAuthenticationChain(List<AuthenticationIntegration> chain) {
        synchronized (revisionLock) {
            Set<String> affectedNames = new HashSet<>();
            for (AuthenticationIntegration existing : this.chain) {
                if (existing != null) {
                    affectedNames.add(existing.getName());
                }
            }
            if (chain != null) {
                for (AuthenticationIntegration next : chain) {
                    if (next != null) {
                        affectedNames.add(next.getName());
                    }
                }
            }
            Map<String, AuthenticationIntegration> beforeByName = new HashMap<>();
            for (String name : affectedNames) {
                beforeByName.put(name, findCurrentLocked(name));
            }
            this.chain.clear();
            if (chain != null) {
                this.chain.addAll(chain);
            }
            for (String name : affectedNames) {
                updateRevisionTokenLocked(name, beforeByName.get(name), findCurrentLocked(name));
            }
        }
    }

    /**
     * Get the default fallback integration (usually password).
     *
     * @return the default integration, or null
     */
    public AuthenticationIntegration getDefaultPasswordIntegration() {
        return defaultIntegration;
    }

    /**
     * Set the default fallback integration.
     *
     * @param integration the default integration
     */
    public void setDefaultPasswordIntegration(AuthenticationIntegration integration) {
        synchronized (revisionLock) {
            Set<String> affectedNames = new HashSet<>();
            if (defaultIntegration != null) {
                affectedNames.add(defaultIntegration.getName());
            }
            if (integration != null) {
                affectedNames.add(integration.getName());
            }
            Map<String, AuthenticationIntegration> beforeByName = new HashMap<>();
            for (String name : affectedNames) {
                beforeByName.put(name, findCurrentLocked(name));
            }
            this.defaultIntegration = integration;
            for (String name : affectedNames) {
                updateRevisionTokenLocked(name, beforeByName.get(name), findCurrentLocked(name));
            }
        }
    }

    /**
     * Resolve the current effective integration together with its revision identity token.
     *
     * @param name integration name
     * @return versioned integration snapshot, or null if not currently registered
     */
    public VersionedIntegration resolveCurrent(String name) {
        if (name == null) {
            return null;
        }
        synchronized (revisionLock) {
            AuthenticationIntegration current = findCurrentLocked(name);
            if (current == null) {
                return null;
            }
            Object token = revisionTokens.computeIfAbsent(name, k -> new Object());
            return new VersionedIntegration(current, token);
        }
    }

    /**
     * Check whether {@code expectedRevision} is still the current revision for {@code name}.
     *
     * @param name integration name
     * @param expectedRevision expected revision token
     * @return true if unchanged
     */
    public boolean isCurrentRevision(String name, Object expectedRevision) {
        if (name == null || expectedRevision == null) {
            return false;
        }
        synchronized (revisionLock) {
            return revisionTokens.get(name) == expectedRevision;
        }
    }

    /**
     * Execute {@code action} atomically under the registry revision lock iff {@code expectedRevision} is current.
     *
     * @param name integration name
     * @param expectedRevision expected revision token
     * @param action publication action to execute while revision remains current
     * @return true if action executed; false if revision was superseded
     */
    public boolean runIfCurrentRevision(String name, Object expectedRevision, Runnable action) {
        if (name == null || expectedRevision == null) {
            return false;
        }
        Objects.requireNonNull(action, "action");
        synchronized (revisionLock) {
            if (revisionTokens.get(name) != expectedRevision) {
                return false;
            }
            action.run();
            return true;
        }
    }

    /**
     * Clear all integrations.
     */
    public void clear() {
        synchronized (revisionLock) {
            integrations.clear();
            chain.clear();
            defaultIntegration = null;
            revisionTokens.clear();
        }
    }

    private AuthenticationIntegration findCurrentLocked(String name) {
        AuthenticationIntegration direct = integrations.get(name);
        if (direct != null) {
            return direct;
        }
        for (AuthenticationIntegration entry : chain) {
            if (entry != null && Objects.equals(entry.getName(), name)) {
                return entry;
            }
        }
        AuthenticationIntegration fallback = defaultIntegration;
        if (fallback != null && Objects.equals(fallback.getName(), name)) {
            return fallback;
        }
        return null;
    }

    private void updateRevisionTokenLocked(
            String name, AuthenticationIntegration before, AuthenticationIntegration after) {
        if (after == null) {
            revisionTokens.remove(name);
        } else if (before == null || !hasSameRuntimeConfig(before, after)) {
            revisionTokens.put(name, new Object());
        } else {
            revisionTokens.computeIfAbsent(name, k -> new Object());
        }
    }

    private static boolean hasSameRuntimeConfig(
            AuthenticationIntegration left, AuthenticationIntegration right) {
        return Objects.equals(left.getType(), right.getType())
                && Objects.equals(left.getProperties(), right.getProperties());
    }

    /**
     * Immutable pairing of an effective integration snapshot and its revision identity token.
     */
    public static final class VersionedIntegration {
        private final AuthenticationIntegration integration;
        private final Object revisionToken;

        public VersionedIntegration(AuthenticationIntegration integration, Object revisionToken) {
            this.integration = Objects.requireNonNull(integration, "integration");
            this.revisionToken = Objects.requireNonNull(revisionToken, "revisionToken");
        }

        public AuthenticationIntegration getIntegration() {
            return integration;
        }

        public Object getRevisionToken() {
            return revisionToken;
        }
    }
}
