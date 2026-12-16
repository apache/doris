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

package org.apache.iceberg.gcp.gcs;

import org.apache.iceberg.EnvironmentContext;
import org.apache.iceberg.gcp.GCPProperties;
import org.apache.iceberg.io.CloseableGroup;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.rest.credentials.Credential;
import org.apache.iceberg.util.SerializableMap;
import org.apache.iceberg.util.SerializableSupplier;

import com.google.api.gax.rpc.FixedHeaderProvider;
import com.google.auth.oauth2.AccessToken;
import com.google.auth.oauth2.OAuth2CredentialsWithRefresh;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageOptions;
import org.apache.doris.filesystem.gcs.auth.GcsOAuthTokenValidator;

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Keeps an SDK client bound to the same vended scope when its OAuth token expires. */
public final class PrefixAwareGcsFileIO extends GCSFileIO {
    private static final long serialVersionUID = 1L;
    private static final String USER_AGENT = "gcsfileio/" + EnvironmentContext.get();
    private final ScopedClient scopedClient;
    private final SerializableMap<String, String> originalProperties;
    private final GCPProperties options;

    public PrefixAwareGcsFileIO(Map<String, String> properties, String prefix) {
        this(new ScopedClient(properties, prefix), properties);
    }

    private PrefixAwareGcsFileIO(ScopedClient client, Map<String, String> properties) {
        super(client);
        this.scopedClient = client;
        this.originalProperties = SerializableMap.copyOf(properties);
        this.options = new GCPProperties(properties);
        Map<String, String> internal = new HashMap<>(properties);
        // The SDK analytics factory creates separate credentials; both readers must share our scoped token.
        internal.put(GCPProperties.GCS_ANALYTICS_CORE_ENABLED, "false");
        super.initialize(internal);
        // No SDK credential list: its scheduled refresh replaces the list but leaves existing clients unchanged.
    }

    @Override
    public Map<String, String> properties() {
        return originalProperties.immutableMap();
    }

    @Override
    public InputFile newInputFile(String path) {
        GCSInputFile file = (GCSInputFile) super.newInputFile(path);
        return new GCSInputFile(file.storage(), scopedClient.fileSystem(), file.blobId(),
                null, options, file.metrics());
    }

    @Override
    public InputFile newInputFile(String path, long length) {
        GCSInputFile file = (GCSInputFile) super.newInputFile(path, length);
        return new GCSInputFile(file.storage(), scopedClient.fileSystem(), file.blobId(),
                length > 0 ? Long.valueOf(length) : null, options, file.metrics());
    }

    @Override
    public OutputFile newOutputFile(String path) {
        GCSOutputFile file = (GCSOutputFile) super.newOutputFile(path);
        return new GCSOutputFile(file.storage(), scopedClient.fileSystem(), file.blobId(), options, file.metrics());
    }

    @Override
    public void close() {
        try {
            super.close();
        } finally {
            scopedClient.close();
        }
    }

    private static final class ScopedClient implements SerializableSupplier<Storage>, Closeable {
        private static final long serialVersionUID = 1L;
        private final Map<String, String> properties;
        private final String prefix;
        private final GCPProperties options;
        private transient Storage storage;
        private transient OAuth2CredentialsWithRefresh credentials;
        private transient OAuth2RefreshCredentialsHandler handler;
        private transient int activeRefreshes;
        private transient AutoCloseable fileSystem;
        private boolean closed;

        private ScopedClient(Map<String, String> properties, String prefix) {
            this.properties = SerializableMap.copyOf(properties);
            this.prefix = prefix;
            this.options = new GCPProperties(properties);
        }

        private OAuth2CredentialsWithRefresh credentials() {
            if (credentials == null) {
                credentials = OAuth2CredentialsWithRefresh.newBuilder().setAccessToken(new AccessToken(
                        options.oauth2Token().orElseThrow(), options.oauth2TokenExpiresAt().orElse(null)))
                        .setRefreshHandler(this::refreshAccessToken).build();
            }
            return credentials;
        }

        @Override
        public synchronized Storage get() {
            if (closed) {
                throw new IllegalStateException("FileIO is closed");
            }
            if (storage == null) {
                StorageOptions.Builder builder = StorageOptions.newBuilder();
                builder.setHeaderProvider(FixedHeaderProvider.create(Map.of("User-agent", USER_AGENT)));
                options.projectId().ifPresent(builder::setProjectId);
                options.clientLibToken().ifPresent(builder::setClientLibToken);
                options.serviceHost().ifPresent(builder::setHost);
                builder.setCredentials(credentials());
                storage = builder.build().getService();
            }
            return storage;
        }

        private synchronized AutoCloseable fileSystem() {
            if (!options.isGcsAnalyticsCoreEnabled()) {
                return null;
            }
            if (closed) {
                throw new IllegalStateException("FileIO is closed");
            }
            if (fileSystem == null) {
                Map<String, String> analyticsProperties = new HashMap<>(properties);
                analyticsProperties.put("gcs.user-agent", USER_AGENT);
                fileSystem = AnalyticsCoreUtil.createFileSystem(analyticsProperties, credentials());
            }
            return fileSystem;
        }

        private AccessToken refreshAccessToken() {
            OAuth2RefreshCredentialsHandler refreshHandler;
            synchronized (this) {
                if (closed) {
                    throw new IllegalStateException("FileIO is closed");
                }
                if (handler == null) {
                    handler = OAuth2RefreshCredentialsHandler.create(properties);
                }
                refreshHandler = handler;
                activeRefreshes++;
            }
            try {
                // HTTP must not hold the client monitor: readers and close must progress during a slow refresh.
                AccessToken token = refreshedToken(refreshHandler.fetchCredentials().credentials());
                synchronized (this) {
                    if (closed) {
                        throw new IllegalStateException("FileIO is closed");
                    }
                    return token;
                }
            } finally {
                OAuth2RefreshCredentialsHandler retired = null;
                synchronized (this) {
                    activeRefreshes--;
                    if (closed && activeRefreshes == 0) {
                        retired = handler;
                        handler = null;
                    }
                }
                if (retired != null) {
                    retired.close();
                }
            }
        }

        private AccessToken refreshedToken(List<Credential> replacements) {
            Credential selected = null;
            for (Credential candidate : replacements) {
                if (prefix.equals(candidate.prefix())) {
                    selected = candidate;
                }
            }
            // A client can serve many files in this scope; replacing its identity with another prefix is unsafe.
            if (selected == null) {
                throw new IllegalArgumentException("Missing refreshed GCS credential for selected prefix");
            }
            Map<String, String> config = selected.config();
            for (String key : new String[] {
                    GCPProperties.GCS_OAUTH2_TOKEN, GCPProperties.GCS_OAUTH2_TOKEN_EXPIRES_AT}) {
                if (!config.containsKey(key)) {
                    throw new IllegalArgumentException("Invalid vended GCS credential: " + key);
                }
            }
            GcsOAuthTokenValidator.validate(config);
            return new AccessToken(config.get(GCPProperties.GCS_OAUTH2_TOKEN),
                    new Date(Long.parseLong(config.get(GCPProperties.GCS_OAUTH2_TOKEN_EXPIRES_AT))));
        }

        @Override
        public synchronized void close() {
            if (!closed) {
                closed = true;
                // Supplied clients and refresh handlers are independently owned, rather than closed by GCSFileIO.
                try (CloseableGroup resources = new CloseableGroup()) {
                    resources.setSuppressCloseFailure(true);
                    resources.addCloseable(fileSystem);
                    resources.addCloseable(storage);
                    // The last in-flight refresh owns its handler until lazy HTTP initialization has finished.
                    resources.addCloseable(activeRefreshes == 0 ? handler : null);
                } catch (IOException failure) {
                    throw new UncheckedIOException("Failed to close scoped GCS clients", failure);
                } finally {
                    fileSystem = null;
                    storage = null;
                    if (activeRefreshes == 0) {
                        handler = null;
                    }
                    credentials = null;
                }
            }
        }
    }
}
