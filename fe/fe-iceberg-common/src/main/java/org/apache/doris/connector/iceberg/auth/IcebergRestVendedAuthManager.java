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

import org.apache.iceberg.catalog.SessionCatalog.SessionContext;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.rest.HTTPRequest;
import org.apache.iceberg.rest.RESTClient;
import org.apache.iceberg.rest.auth.AuthManager;
import org.apache.iceberg.rest.auth.AuthManagers;
import org.apache.iceberg.rest.auth.AuthProperties;
import org.apache.iceberg.rest.auth.AuthSession;

import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Wraps an Iceberg REST catalog's {@link AuthManager} so storage credential refreshes share its live
 * authentication and lifetime.
 *
 * <p>Operates in two modes:
 * <ul>
 *   <li>Catalog-owned mode (initialized via {@link #initSession}): owns the delegate {@link AuthManager}
 *       and registers a {@link GcsVendedCredentials.CatalogCredentials} context until {@link #close()}.</li>
 *   <li>Borrowed mode (loaded directly by a table {@code FileIO} without {@link #initSession}):
 *       forwards request signing to the live catalog context without owning its lifecycle.</li>
 * </ul>
 */
public final class IcebergRestVendedAuthManager implements AuthManager {
    public static final String PROPERTY_PREFIX = "doris.vended-credentials.";
    public static final String CONTEXT_ID = PROPERTY_PREFIX + "context-id";

    static final String REST_SIGV4_ENABLED = "rest.sigv4-enabled";
    static final String SESSION_ID = PROPERTY_PREFIX + "session.id";

    private static final String DELEGATE_TYPE = PROPERTY_PREFIX + "auth-type";
    private static final String DELEGATE_SIGV4 = PROPERTY_PREFIX + "sigv4-enabled";
    private static final String SESSION_PREFIX = PROPERTY_PREFIX + "session.";
    private static final String SESSION_IDENTITY = SESSION_PREFIX + "identity";
    private static final String SESSION_CREDENTIAL_PREFIX = SESSION_PREFIX + "credential.";
    private static final String SESSION_PROPERTY_PREFIX = SESSION_PREFIX + "property.";

    private static final Map<String, GcsVendedCredentials.CatalogCredentials> CONTEXTS = new ConcurrentHashMap<>();

    private final String name;
    private AuthManager delegate;
    private String contextId;
    private GcsVendedCredentials.CatalogCredentials catalogContext;
    private boolean closed;

    public IcebergRestVendedAuthManager(String name) {
        this.name = name;
    }

    /** Install before RESTCatalog.initialize so its normal init/catalog/table auth flows remain authoritative. */
    public static void configure(Map<String, String> properties) {
        properties.put(CONTEXT_ID, UUID.randomUUID().toString());
        properties.remove(DELEGATE_TYPE);
        properties.remove(DELEGATE_SIGV4);
        String type = properties.put(AuthProperties.AUTH_TYPE, IcebergRestVendedAuthManager.class.getName());
        if (type != null && !IcebergRestVendedAuthManager.class.getName().equals(type)) {
            properties.put(DELEGATE_TYPE, type);
        }
        String sigv4 = properties.remove(REST_SIGV4_ENABLED);
        if (sigv4 != null) {
            properties.put(DELEGATE_SIGV4, sigv4);
        }
    }

    public static Map<String, String> withSession(Map<String, String> properties, SessionContext context) {
        Map<String, String> result = new HashMap<>(properties);
        if (context != null && context.credentials() != null && !context.credentials().isEmpty()) {
            result.put(SESSION_ID, context.sessionId());
            if (context.identity() != null) {
                result.put(SESSION_IDENTITY, context.identity());
            }
            context.credentials().forEach((key, value) -> result.put(SESSION_CREDENTIAL_PREFIX + key, value));
            if (context.properties() != null) {
                context.properties().forEach((key, value) -> result.put(SESSION_PROPERTY_PREFIX + key, value));
            }
        }
        return result;
    }

    public static GcsVendedCredentials.CatalogCredentials lookupContext(Map<String, String> properties) {
        String id = properties.get(CONTEXT_ID);
        GcsVendedCredentials.CatalogCredentials context = id == null ? null : CONTEXTS.get(id);
        if (context == null) {
            throw new VendedCredentialsException(
                    "GCS refresh requires a live REST catalog authentication context", null);
        }
        return context;
    }

    static AuthSession contextualSession(AuthManager manager, AuthSession catalog, Map<String, String> properties) {
        if (!properties.containsKey(SESSION_ID)) {
            return catalog;
        }
        Map<String, String> credentials = new HashMap<>();
        Map<String, String> contextProperties = new HashMap<>();
        properties.forEach((key, value) -> {
            if (key.startsWith(SESSION_CREDENTIAL_PREFIX)) {
                credentials.put(key.substring(SESSION_CREDENTIAL_PREFIX.length()), value);
            } else if (key.startsWith(SESSION_PROPERTY_PREFIX)) {
                contextProperties.put(key.substring(SESSION_PROPERTY_PREFIX.length()), value);
            }
        });
        return manager.contextualSession(new SessionContext(properties.get(SESSION_ID),
                properties.get(SESSION_IDENTITY), credentials, contextProperties), catalog);
    }

    static Map<String, String> delegateProperties(Map<String, String> properties) {
        Map<String, String> result = new HashMap<>(properties);
        String currentType = result.get(AuthProperties.AUTH_TYPE);
        String delegateType = result.remove(DELEGATE_TYPE);
        if (IcebergRestVendedAuthManager.class.getName().equals(currentType)) {
            if (delegateType != null) {
                result.put(AuthProperties.AUTH_TYPE, delegateType);
            } else {
                result.remove(AuthProperties.AUTH_TYPE);
            }
        }
        String delegateSigv4 = result.remove(DELEGATE_SIGV4);
        if (delegateSigv4 != null && !result.containsKey(REST_SIGV4_ENABLED)) {
            result.put(REST_SIGV4_ENABLED, delegateSigv4);
        }
        result.keySet().removeIf(key -> key.startsWith(PROPERTY_PREFIX));
        return result;
    }

    @Override
    public AuthSession initSession(RESTClient client, Map<String, String> properties) {
        contextId = properties.get(CONTEXT_ID);
        Map<String, String> original = delegateProperties(properties);
        delegate = AuthManagers.loadAuthManager(name, original);
        return delegate.initSession(client, original);
    }

    @Override
    public AuthSession catalogSession(RESTClient client, Map<String, String> properties) {
        if (delegate == null) {
            return borrowedSession(properties);
        }
        if (contextId == null) {
            throw new IllegalStateException("Missing REST catalog credential context id");
        }
        AuthSession session = delegate.catalogSession(client, delegateProperties(properties));
        GcsVendedCredentials.CatalogCredentials created =
                new GcsVendedCredentials.CatalogCredentials(client, delegate, session, properties);
        if (CONTEXTS.putIfAbsent(contextId, created) != null) {
            created.close();
            session.close();
            throw new IllegalStateException("Duplicate REST catalog credential context");
        }
        catalogContext = created;
        return session;
    }

    @Override
    public AuthSession contextualSession(SessionContext context, AuthSession parent) {
        return requireDelegate().contextualSession(context, parent);
    }

    @Override
    public AuthSession tableSession(TableIdentifier table, Map<String, String> properties, AuthSession parent) {
        return requireDelegate().tableSession(table, properties, parent);
    }

    @Override
    public AuthSession tableSession(RESTClient client, Map<String, String> properties) {
        return delegate == null ? borrowedSession(properties)
                : delegate.tableSession(client, delegateProperties(properties));
    }

    @Override
    public synchronized void close() {
        if (!closed) {
            closed = true;
            if (catalogContext != null) {
                CONTEXTS.remove(contextId, catalogContext);
                catalogContext.close();
            }
            if (delegate != null) {
                delegate.close();
            }
        }
    }

    private AuthManager requireDelegate() {
        if (delegate == null) {
            throw new IllegalStateException("Borrowed vended auth manager has no catalog delegate");
        }
        return delegate;
    }

    /**
     * Iceberg's native GCS FileIO may instantiate a refresh auth manager directly without calling
     * {@link #initSession}. Borrow the live catalog session so closing that FileIO never closes
     * the catalog's authentication.
     */
    private static AuthSession borrowedSession(Map<String, String> properties) {
        lookupContext(properties); // Fail immediately when the catalog has already closed.
        return new AuthSession() {
            @Override
            public HTTPRequest authenticate(HTTPRequest request) {
                return lookupContext(properties).resolveTableAuthSession(properties).authenticate(request);
            }

            @Override
            public void close() {
                // The catalog owns this session.
            }
        };
    }
}
