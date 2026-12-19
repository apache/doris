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
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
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
    private volatile AuthenticationIntegration defaultIntegration;
    private volatile RegistrySnapshot snapshot = RegistrySnapshot.EMPTY;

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
            integrations.put(name, integration);
            rebuildDirectSnapshotLocked();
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
            integrations.remove(name);
            chain.removeIf(i -> i != null && Objects.equals(i.getName(), name));
            if (defaultIntegration != null && Objects.equals(defaultIntegration.getName(), name)) {
                defaultIntegration = null;
            }
            rebuildAllSnapshotsLocked();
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
            this.chain.clear();
            if (chain != null) {
                this.chain.addAll(chain);
            }
            rebuildUnboundSnapshotLocked();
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
            this.defaultIntegration = integration;
            rebuildUnboundSnapshotLocked();
        }
    }

    /**
     * Resolve the current effective integration together with its revision identity token for {@code scope}.
     *
     * @param name integration name
     * @param scope resolution scope matching direct binding or chain/default fallback
     * @return versioned integration snapshot, or null if not currently registered in {@code scope}
     */
    public VersionedIntegration resolveCurrent(String name, CandidateScope scope) {
        if (name == null || scope == null) {
            return null;
        }
        return snapshot.get(name, scope);
    }

    /**
     * Check whether {@code expectedRevision} is still the current revision for {@code name} in {@code scope}.
     *
     * @param name integration name
     * @param scope resolution scope
     * @param expectedRevision expected revision token
     * @return true if unchanged
     */
    public boolean isCurrentRevision(String name, CandidateScope scope, Object expectedRevision) {
        if (name == null || scope == null || expectedRevision == null) {
            return false;
        }
        VersionedIntegration current = snapshot.get(name, scope);
        return current != null && current.getRevisionToken() == expectedRevision;
    }

    /**
     * Execute {@code action} atomically under the registry revision lock iff {@code expectedRevision} is current.
     *
     * @param name integration name
     * @param scope resolution scope
     * @param expectedRevision expected revision token
     * @param action publication action to execute while revision remains current
     * @return true if action executed; false if revision was superseded
     */
    public boolean runIfCurrentRevision(
            String name, CandidateScope scope, Object expectedRevision, Runnable action) {
        if (name == null || scope == null || expectedRevision == null) {
            return false;
        }
        Objects.requireNonNull(action, "action");
        synchronized (revisionLock) {
            VersionedIntegration current = snapshot.get(name, scope);
            if (current == null || current.getRevisionToken() != expectedRevision) {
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
            snapshot = RegistrySnapshot.EMPTY;
        }
    }

    private void rebuildDirectSnapshotLocked() {
        Map<String, VersionedIntegration> previousDirect = snapshot.directByName;
        Map<String, VersionedIntegration> nextDirect = buildDirectMapLocked(previousDirect);
        snapshot = new RegistrySnapshot(nextDirect, snapshot.unboundByName);
    }

    private void rebuildUnboundSnapshotLocked() {
        Map<String, VersionedIntegration> previousUnbound = snapshot.unboundByName;
        Map<String, VersionedIntegration> nextUnbound = buildUnboundMapLocked(previousUnbound);
        snapshot = new RegistrySnapshot(snapshot.directByName, nextUnbound);
    }

    private void rebuildAllSnapshotsLocked() {
        RegistrySnapshot current = snapshot;
        Map<String, VersionedIntegration> nextDirect = buildDirectMapLocked(current.directByName);
        Map<String, VersionedIntegration> nextUnbound = buildUnboundMapLocked(current.unboundByName);
        snapshot = new RegistrySnapshot(nextDirect, nextUnbound);
    }

    private Map<String, VersionedIntegration> buildDirectMapLocked(
            Map<String, VersionedIntegration> previousDirect) {
        if (integrations.isEmpty()) {
            return Collections.emptyMap();
        }
        Map<String, VersionedIntegration> nextDirect = new HashMap<>();
        for (Map.Entry<String, AuthenticationIntegration> entry : integrations.entrySet()) {
            AuthenticationIntegration value = entry.getValue();
            if (value != null) {
                nextDirect.put(entry.getKey(), buildVersioned(value, previousDirect.get(entry.getKey())));
            }
        }
        return Collections.unmodifiableMap(nextDirect);
    }

    private Map<String, VersionedIntegration> buildUnboundMapLocked(
            Map<String, VersionedIntegration> previousUnbound) {
        Map<String, VersionedIntegration> nextUnbound = new HashMap<>();
        for (AuthenticationIntegration entry : chain) {
            if (entry == null) {
                continue;
            }
            String name = entry.getName();
            if (!nextUnbound.containsKey(name)) {
                nextUnbound.put(name, buildVersioned(entry, previousUnbound.get(name)));
            }
        }
        AuthenticationIntegration fallback = defaultIntegration;
        if (fallback != null) {
            String name = fallback.getName();
            if (!nextUnbound.containsKey(name)) {
                nextUnbound.put(name, buildVersioned(fallback, previousUnbound.get(name)));
            }
        }
        return nextUnbound.isEmpty() ? Collections.emptyMap() : Collections.unmodifiableMap(nextUnbound);
    }

    private static VersionedIntegration buildVersioned(
            AuthenticationIntegration current, VersionedIntegration previous) {
        if (previous != null && hasSameRuntimeConfig(previous.getIntegration(), current)) {
            return new VersionedIntegration(current, previous.getRevisionToken());
        }
        return new VersionedIntegration(current, new Object());
    }

    private static boolean hasSameRuntimeConfig(
            AuthenticationIntegration left, AuthenticationIntegration right) {
        return Objects.equals(left.getType(), right.getType())
                && Objects.equals(left.getProperties(), right.getProperties());
    }

    /**
     * Scope identifying whether a candidate comes from a direct user binding or the chain/default fallback.
     */
    public enum CandidateScope {
        DIRECT,
        CHAIN_OR_DEFAULT
    }

    private static final class RegistrySnapshot {
        private static final RegistrySnapshot EMPTY = new RegistrySnapshot(
                Collections.emptyMap(), Collections.emptyMap());

        private final Map<String, VersionedIntegration> directByName;
        private final Map<String, VersionedIntegration> unboundByName;

        private RegistrySnapshot(
                Map<String, VersionedIntegration> directByName,
                Map<String, VersionedIntegration> unboundByName) {
            this.directByName = directByName;
            this.unboundByName = unboundByName;
        }

        private VersionedIntegration get(String name, CandidateScope scope) {
            return scope == CandidateScope.DIRECT ? directByName.get(name) : unboundByName.get(name);
        }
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
