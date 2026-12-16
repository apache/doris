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

package org.apache.doris.connector.iceberg.auth;

import org.apache.doris.filesystem.gcs.auth.GcpCredential;
import org.apache.doris.filesystem.gcs.auth.GcpCredentialProviderType;

import com.google.auth.oauth2.AccessToken;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.gcp.GCPProperties;
import org.apache.iceberg.rest.ErrorHandlers;
import org.apache.iceberg.rest.RESTClient;
import org.apache.iceberg.rest.auth.AuthManager;
import org.apache.iceberg.rest.auth.AuthSession;
import org.apache.iceberg.rest.auth.OAuth2Properties;
import org.apache.iceberg.rest.credentials.Credential;
import org.apache.iceberg.rest.responses.LoadCredentialsResponse;

import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/** Shares table credentials between FE clients and scan snapshots, using catalog-owned authentication. */
public final class GcsVendedCredentials {
    private static final List<String> OAUTH2_CREDENTIAL_KEYS = ImmutableList.of(
            OAuth2Properties.TOKEN,
            OAuth2Properties.CREDENTIAL,
            OAuth2Properties.ACCESS_TOKEN_TYPE,
            OAuth2Properties.REFRESH_TOKEN_TYPE,
            OAuth2Properties.ID_TOKEN_TYPE,
            OAuth2Properties.JWT_TOKEN_TYPE,
            OAuth2Properties.SAML1_TOKEN_TYPE,
            OAuth2Properties.SAML2_TOKEN_TYPE);

    private GcsVendedCredentials() {
    }

    public static boolean isRefreshEnabled(Map<String, String> properties) {
        String endpoint = properties.get(GCPProperties.GCS_OAUTH2_REFRESH_CREDENTIALS_ENDPOINT);
        return endpoint != null && !endpoint.isBlank()
                && Boolean.parseBoolean(properties.getOrDefault(
                        GCPProperties.GCS_OAUTH2_REFRESH_CREDENTIALS_ENABLED, "true"));
    }

    /** Table-scoped server credentials override the catalog's ambient GCP identity. */
    public static Map<String, String> applyVendedGcsProperties(Map<String, String> properties) {
        Map<String, String> result = new HashMap<>(properties);
        if (properties.containsKey(GcpCredential.ICEBERG_OAUTH2_TOKEN)) {
            result.put(GcpCredential.OAUTH2_TOKEN, properties.get(GcpCredential.ICEBERG_OAUTH2_TOKEN));
            result.remove(GcpCredential.OAUTH2_TOKEN_EXPIRES_AT);
            if (properties.containsKey(GcpCredential.ICEBERG_OAUTH2_TOKEN_EXPIRES_AT)) {
                result.put(GcpCredential.OAUTH2_TOKEN_EXPIRES_AT,
                        properties.get(GcpCredential.ICEBERG_OAUTH2_TOKEN_EXPIRES_AT));
            }
            result.put(GcpCredential.CREDENTIAL_PROVIDER_TYPE, GcpCredentialProviderType.ACCESS_TOKEN.name());
            result.remove(GcpCredential.IMPERSONATION_SERVICE_ACCOUNT);
        }
        return result;
    }

    public static GoogleCredentials createCredentials(AccessToken initialToken, Map<String, String> properties) {
        return IcebergRestVendedAuthManager.lookupContext(properties)
                .getOrCreateCredentials(initialToken, properties);
    }

    public static Map<String, String> currentProperties(Map<String, String> properties) {
        if (!properties.containsKey(GCPProperties.GCS_OAUTH2_TOKEN)
                || !properties.containsKey(GCPProperties.GCS_OAUTH2_TOKEN_EXPIRES_AT)
                || !isRefreshEnabled(properties)) {
            return properties;
        }
        try {
            long expiresAt = Long.parseLong(properties.get(GCPProperties.GCS_OAUTH2_TOKEN_EXPIRES_AT));
            AccessToken initial = new AccessToken(properties.get(GCPProperties.GCS_OAUTH2_TOKEN), new Date(expiresAt));
            GoogleCredentials credentials = createCredentials(initial, properties);
            // The Google auth library serializes concurrent FE and scan refreshes.
            credentials.refreshIfExpired();
            AccessToken token = credentials.getAccessToken();
            Map<String, String> current = new HashMap<>(properties);
            current.put(GCPProperties.GCS_OAUTH2_TOKEN, token.getTokenValue());
            current.put(GCPProperties.GCS_OAUTH2_TOKEN_EXPIRES_AT,
                    Long.toString(token.getExpirationTime().getTime()));
            return current;
        } catch (Exception e) {
            throw new VendedCredentialsException("Failed to refresh catalog-vended GCS credentials", e);
        }
    }

    /** Returns true when a serialized FileIO carries a vended GCS token or FE-only REST auth state. */
    public static boolean requiresSnapshotSanitization(Map<String, String> properties) {
        if (properties.containsKey(GCPProperties.GCS_OAUTH2_TOKEN)) {
            return true;
        }
        for (String key : properties.keySet()) {
            if (key.startsWith(IcebergRestVendedAuthManager.PROPERTY_PREFIX)) {
                return true;
            }
        }
        return false;
    }

    /** A BE query may use only the current storage token, never catalog authentication or FE context. */
    public static Map<String, String> snapshotProperties(Map<String, String> properties) {
        boolean hasGcsToken = properties.containsKey(GCPProperties.GCS_OAUTH2_TOKEN);
        Map<String, String> snapshot = new HashMap<>(hasGcsToken ? currentProperties(properties) : properties);
        OAUTH2_CREDENTIAL_KEYS.forEach(snapshot::remove);
        snapshot.remove(OAuth2Properties.OAUTH2_SERVER_URI);
        snapshot.remove(IcebergRestVendedAuthManager.REST_SIGV4_ENABLED);
        snapshot.remove(GCPProperties.GCS_OAUTH2_REFRESH_CREDENTIALS_ENDPOINT);
        snapshot.keySet().removeIf(key -> key.startsWith(IcebergRestVendedAuthManager.PROPERTY_PREFIX)
                || key.startsWith("rest.auth.")
                || key.equalsIgnoreCase("header.Authorization"));
        if (hasGcsToken) {
            snapshot.put(GCPProperties.GCS_OAUTH2_REFRESH_CREDENTIALS_ENABLED, "false");
        }
        return snapshot;
    }

    /** No per-table HTTP clients, auth managers, renewal tasks or GC-dependent resource cleanup. */
    public static final class CatalogCredentials implements AutoCloseable {
        private final RESTClient client;
        private final AuthManager manager;
        private final AuthSession catalogSession;
        private final Map<String, String> catalogProperties;
        // These entries contain only storage-token state. Eviction can safely reconstruct it using
        // the live catalog session, unlike eviction of independent authentication sessions.
        private final Cache<Map<String, String>, GoogleCredentials> recentTokens =
                CacheBuilder.newBuilder().maximumSize(1024).build();
        // A live FE client keeps its credential canonical even after the recent-token cache evicts it.
        // Weak values contain no independently owned connections or authentication renewal tasks.
        private final Cache<Map<String, String>, GoogleCredentials> liveTokens =
                CacheBuilder.newBuilder().weakValues().build();
        private final ReentrantReadWriteLock lifecycle = new ReentrantReadWriteLock();
        private volatile boolean closed;

        public CatalogCredentials(RESTClient client, AuthManager manager, AuthSession catalogSession,
                Map<String, String> properties) {
            this.client = client;
            this.manager = manager;
            this.catalogSession = catalogSession;
            this.catalogProperties = ImmutableMap.copyOf(properties);
        }

        private void ensureOpen() {
            if (closed) {
                throw new IllegalStateException("REST catalog credential context is closed");
            }
        }

        public AuthSession resolveTableAuthSession(Map<String, String> properties) {
            ensureOpen();
            Map<String, String> overrides = IcebergRestVendedAuthManager.delegateProperties(properties);
            // FileIO properties include the catalog's original token. Do not reinterpret that
            // stale copy as a table-specific override of the catalog's live auth session.
            StringBuilder overrideFingerprint = new StringBuilder();
            for (String key : OAUTH2_CREDENTIAL_KEYS) {
                overrides.remove(key, catalogProperties.get(key));
                String tableOverride = overrides.get(key);
                if (tableOverride != null) {
                    overrideFingerprint.append('\0').append(key).append('=').append(tableOverride);
                }
            }
            // Keep expiry, scope and exchange options: a table token may need the same values
            // as the catalog token, but still owns a distinct authentication session.
            String endpoint = properties.getOrDefault(GCPProperties.GCS_OAUTH2_REFRESH_CREDENTIALS_ENDPOINT, "gcs");
            String scopeSeed = endpoint + "\0"
                    + properties.getOrDefault(IcebergRestVendedAuthManager.SESSION_ID, "")
                    + overrideFingerprint;
            TableIdentifier scope = TableIdentifier.of("gcs-credentials",
                    UUID.nameUUIDFromBytes(scopeSeed.getBytes(StandardCharsets.UTF_8)).toString());
            return manager.tableSession(scope, overrides,
                    IcebergRestVendedAuthManager.contextualSession(manager, catalogSession, properties));
        }

        private GoogleCredentials getOrCreateCredentials(AccessToken initial, Map<String, String> properties) {
            lifecycle.readLock().lock();
            try {
                ensureOpen();
                if (initial.getExpirationTime() == null || initial.getExpirationTime().getTime() <= 0) {
                    throw new IllegalArgumentException("Refreshable GCS credentials require a token expiration");
                }
                Map<String, String> identity = new HashMap<>(properties);
                identity.put(GCPProperties.GCS_OAUTH2_REFRESH_CREDENTIALS_ENDPOINT,
                        new GCPProperties(properties).oauth2RefreshCredentialsEndpoint().orElseThrow(
                                () -> new IllegalArgumentException("GCS credentials refresh endpoint is required")));
                identity.put(GCPProperties.GCS_OAUTH2_TOKEN, initial.getTokenValue());
                identity.put(GCPProperties.GCS_OAUTH2_TOKEN_EXPIRES_AT,
                        Long.toString(initial.getExpirationTime().getTime()));
                // The S3-compatible adapter adds these aliases; they must not fork refresh state.
                identity.remove(GcpCredential.OAUTH2_TOKEN);
                identity.remove(GcpCredential.OAUTH2_TOKEN_EXPIRES_AT);
                identity.remove(GcpCredential.CREDENTIAL_PROVIDER_TYPE);
                identity.remove(GcpCredential.IMPERSONATION_SERVICE_ACCOUNT);
                Map<String, String> key = ImmutableMap.copyOf(identity);
                GoogleCredentials credentials = liveTokens.get(key,
                        () -> new RefreshableCredentials(initial, this, key));
                recentTokens.put(key, credentials);
                return credentials;
            } catch (ExecutionException e) {
                throw new VendedCredentialsException("Failed to create catalog-vended GCS credentials", e.getCause());
            } finally {
                lifecycle.readLock().unlock();
            }
        }

        private AccessToken refresh(Map<String, String> properties) throws IOException {
            // Hold the read lock across the catalog call so close() waits for in-flight refreshes
            // before the enclosing REST catalog closes the shared client and auth manager.
            lifecycle.readLock().lock();
            try {
                ensureOpen();
                String endpoint = properties.get(GCPProperties.GCS_OAUTH2_REFRESH_CREDENTIALS_ENDPOINT);
                LoadCredentialsResponse response = client.withAuthSession(resolveTableAuthSession(properties)).get(
                        endpoint, null, LoadCredentialsResponse.class, ImmutableMap.of(),
                        ErrorHandlers.defaultErrorHandler());
                return extractRefreshedGcsToken(response);
            } catch (RuntimeException e) {
                throw new IOException("Failed to refresh GCS credentials from the catalog", e);
            } finally {
                lifecycle.readLock().unlock();
            }
        }

        private static AccessToken extractRefreshedGcsToken(LoadCredentialsResponse response) throws IOException {
            Set<AccessToken> tokens = new LinkedHashSet<>();
            for (Credential credential : response.credentials()) {
                if (credential.prefix() == null || !credential.prefix().startsWith("gs://")) {
                    continue;
                }
                Map<String, String> config = credential.config();
                String token = config.get(GCPProperties.GCS_OAUTH2_TOKEN);
                String expiresAtRaw = config.get(GCPProperties.GCS_OAUTH2_TOKEN_EXPIRES_AT);
                if (token == null || token.isEmpty() || token.chars().anyMatch(Character::isWhitespace)
                        || expiresAtRaw == null) {
                    throw new IOException("Catalog returned an invalid or incomplete GCS access token");
                }
                long expiration = Long.parseLong(expiresAtRaw);
                if (expiration <= System.currentTimeMillis()) {
                    throw new IOException("Catalog returned an invalid or expired GCS access token");
                }
                tokens.add(new AccessToken(token, new Date(expiration)));
            }
            if (tokens.size() != 1) {
                throw new IOException("Catalog must return exactly one distinct GCS credential, got " + tokens.size());
            }
            return tokens.iterator().next();
        }

        @Override
        public void close() {
            lifecycle.writeLock().lock();
            try {
                closed = true;
                recentTokens.invalidateAll();
                liveTokens.invalidateAll();
                // The enclosing REST catalog closes the shared client, session and auth manager.
            } finally {
                lifecycle.writeLock().unlock();
            }
        }
    }

    private static final class RefreshableCredentials extends GoogleCredentials {
        private final CatalogCredentials owner;
        private final Map<String, String> properties;

        private RefreshableCredentials(AccessToken initial, CatalogCredentials owner, Map<String, String> properties) {
            super(initial);
            this.owner = owner;
            this.properties = properties;
        }

        @Override
        public AccessToken refreshAccessToken() throws IOException {
            return owner.refresh(properties);
        }

        @Override
        public Map<String, List<String>> getRequestMetadata(URI uri) throws IOException {
            owner.ensureOpen();
            return super.getRequestMetadata(uri);
        }
    }
}
