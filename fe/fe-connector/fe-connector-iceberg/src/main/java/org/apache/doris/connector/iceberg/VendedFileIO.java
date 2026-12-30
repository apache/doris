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

package org.apache.doris.connector.iceberg;

import org.apache.doris.filesystem.s3.S3FileSystemProperties;

import com.google.api.gax.rpc.FixedHeaderProvider;
import com.google.auth.Credentials;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageOptions;
import com.google.common.collect.Iterables;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.EnvironmentContext;
import org.apache.iceberg.aws.AwsClientProperties;
import org.apache.iceberg.aws.HttpClientProperties;
import org.apache.iceberg.aws.s3.S3FileIO;
import org.apache.iceberg.aws.s3.S3FileIOProperties;
import org.apache.iceberg.gcp.GCPProperties;
import org.apache.iceberg.gcp.gcs.GCSFileIO;
import org.apache.iceberg.io.DelegateFileIO;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.FileInfo;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.ResolvingFileIO;
import org.apache.iceberg.io.StorageCredential;
import org.apache.iceberg.io.SupportsStorageCredentials;
import org.apache.iceberg.rest.auth.OAuth2Properties;
import software.amazon.awssdk.auth.credentials.AwsSessionCredentials;
import software.amazon.awssdk.services.s3.S3Client;

import java.net.URI;
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/** A table-owned S3/GCS client with per-request credentials. Paths outside its scope keep the SDK's routing. */
final class VendedFileIO implements DelegateFileIO {
    private static final String GCS_USER_AGENT = "gcsfileio/" + EnvironmentContext.get();
    private static final Set<String> CATALOG_SECRET_KEYS = Set.of(
            OAuth2Properties.TOKEN.toLowerCase(Locale.ROOT),
            OAuth2Properties.CREDENTIAL.toLowerCase(Locale.ROOT),
            "gcp.auth.credentials-json",
            "rest.access-key-id",
            "rest.secret-access-key",
            "rest.session-token");

    private final Backend backend;
    private final DelegateFileIO original;
    private final String prefix;
    private final Map<String, String> options;
    private final DelegateFileIO delegate;
    private final Supplier<Map<String, String>> credentials;
    // Manifest tasks share one SDK template per session. Keep it open until all serializers release the table.
    private final Map<Map<String, String>, FileIO> snapshots = new IdentityHashMap<>();

    static VendedFileIO forS3(DelegateFileIO original, String prefix, Map<String, String> options,
            Supplier<Map<String, String>> credentials) {
        return new VendedFileIO(Backend.S3, original, prefix, options, credentials);
    }

    static VendedFileIO forGcs(DelegateFileIO original, String prefix, Map<String, String> options,
            Supplier<Map<String, String>> credentials) {
        return new VendedFileIO(Backend.GCS, original, prefix, options, credentials);
    }

    private VendedFileIO(Backend backend, DelegateFileIO original, String prefix, Map<String, String> options,
            Supplier<Map<String, String>> credentials) {
        this.backend = backend;
        this.original = original;
        this.prefix = prefix;
        this.options = Collections.unmodifiableMap(new HashMap<>(options));
        this.credentials = credentials;
        this.delegate = backend.createDelegate(this.options, credentials);
    }

    boolean isGcs() {
        return backend == Backend.GCS;
    }

    Map<String, String> propertiesFor(String location) {
        // A config-only session may also cover a separate data root that the renewal does not cover.
        if (IcebergVendedCredentials.covers(prefix, location)) {
            return currentProperties();
        }
        return backend.fallbackProperties(original.properties());
    }

    Map<String, String> currentProperties() {
        return backend.planProperties(options, credentials.get());
    }

    private static Map<String, String> rotate(Map<String, String> base, Map<String, String> session,
            String expiryKey) {
        Map<String, String> current = new HashMap<>(base);
        current.remove(expiryKey);
        current.putAll(session);
        return current;
    }

    private Object writeReplace() {
        Map<String, String> session = credentials.get();
        synchronized (snapshots) {
            return snapshots.computeIfAbsent(session, this::snapshot);
        }
    }

    private FileIO snapshot(Map<String, String> session) {
        // Keep the original root for external manifests. SDK prefix matching uses startsWith, so
        // include the directory separator to avoid applying the renewal to sibling directories.
        Object conf = original instanceof ResolvingFileIO ? ((ResolvingFileIO) original).getConf() : null;
        Map<String, String> root = new HashMap<>(original.properties());
        backend.disableSnapshotRefresh(root, false);
        stripCatalogSecrets(root);
        List<StorageCredential> scopes = ((SupportsStorageCredentials) original).credentials();
        Map<String, String> scoped = rotate(
                scopes.isEmpty() ? Map.of() : scopes.get(0).config(), session, backend.expiryKey);
        // Disable SDK refresh on detached snapshots so BE never starts a background refresh timer.
        backend.disableSnapshotRefresh(scoped, true);
        stripCatalogSecrets(scoped);
        String directory = prefix.endsWith("/") ? prefix : prefix + "/";
        return CatalogUtil.loadFileIO(original.getClass().getName(), root, conf,
                List.of(StorageCredential.create(directory, scoped)));
    }

    private static void stripCatalogSecrets(Map<String, String> properties) {
        properties.keySet().removeIf(key -> {
            if (key == null) {
                return false;
            }
            String lower = key.toLowerCase(Locale.ROOT);
            return CATALOG_SECRET_KEYS.contains(lower)
                    || lower.startsWith("rest.auth.")
                    || lower.startsWith("header.")
                    || lower.startsWith("iceberg.rest.");
        });
    }

    private DelegateFileIO io(String path) {
        return IcebergVendedCredentials.covers(prefix, path) ? delegate : original;
    }

    @Override
    public Map<String, String> properties() {
        return original.properties();
    }

    @Override
    public InputFile newInputFile(String path) {
        return io(path).newInputFile(path);
    }

    @Override
    public InputFile newInputFile(String path, long length) {
        return io(path).newInputFile(path, length);
    }

    @Override
    public OutputFile newOutputFile(String path) {
        return io(path).newOutputFile(path);
    }

    @Override
    public void deleteFile(String path) {
        io(path).deleteFile(path);
    }

    @Override
    public void deleteFiles(Iterable<String> paths) {
        for (List<String> batch : Iterables.partition(paths, 1000)) {
            batch.stream().collect(Collectors.groupingBy(this::io)).forEach(DelegateFileIO::deleteFiles);
        }
    }

    @Override
    public Iterable<FileInfo> listPrefix(String path) {
        return io(path).listPrefix(path);
    }

    @Override
    public void deletePrefix(String path) {
        io(path).deletePrefix(path);
    }

    @Override
    public void close() {
        try {
            synchronized (snapshots) {
                snapshots.values().forEach(FileIO::close);
                snapshots.clear();
            }
            delegate.close();
        } finally {
            original.close();
        }
    }

    private enum Backend {
        S3(S3FileIOProperties.SESSION_TOKEN_EXPIRES_AT_MS) {
            @Override
            DelegateFileIO createDelegate(Map<String, String> options, Supplier<Map<String, String>> credentials) {
                S3FileIO s3 = new S3FileIO(() -> s3Client(options, credentials));
                s3.initialize(options);
                return s3;
            }

            @Override
            Map<String, String> planProperties(Map<String, String> options, Map<String, String> session) {
                Map<String, String> current = rotate(options, session, expiryKey);
                // The BE converter prefers Doris aliases over SDK names. Publish the entire session together
                // so an inherited alias cannot pair an old access key with a renewed token.
                current.put(S3FileSystemProperties.ACCESS_KEY, session.get(S3FileIOProperties.ACCESS_KEY_ID));
                current.put(S3FileSystemProperties.SECRET_KEY, session.get(S3FileIOProperties.SECRET_ACCESS_KEY));
                current.put(S3FileSystemProperties.SESSION_TOKEN, session.get(S3FileIOProperties.SESSION_TOKEN));
                return current;
            }

            @Override
            Map<String, String> fallbackProperties(Map<String, String> root) {
                return IcebergVendedCredentials.complete(root) ? planProperties(root, root) : root;
            }

            @Override
            void disableSnapshotRefresh(Map<String, String> properties, boolean scoped) {
                // Iceberg 1.12 schedules a second timer from scoped expiry even with client refresh disabled.
                if (scoped) {
                    properties.remove(S3FileIOProperties.SESSION_TOKEN_EXPIRES_AT_MS);
                }
                properties.put(AwsClientProperties.REFRESH_CREDENTIALS_ENABLED, "false");
            }
        },
        GCS(GCPProperties.GCS_OAUTH2_TOKEN_EXPIRES_AT) {
            @Override
            DelegateFileIO createDelegate(Map<String, String> options, Supplier<Map<String, String>> credentials) {
                Map<String, String> internal = new HashMap<>(options);
                // Disable analytics-core and SDK background refresh so every request signs with our shared source.
                internal.put(GCPProperties.GCS_ANALYTICS_CORE_ENABLED, "false");
                internal.put(GCPProperties.GCS_OAUTH2_REFRESH_CREDENTIALS_ENABLED, "false");
                internal.remove(GCPProperties.GCS_OAUTH2_REFRESH_CREDENTIALS_ENDPOINT);
                internal.remove(GCPProperties.GCS_OAUTH2_TOKEN_EXPIRES_AT);
                GCSFileIO gcs = new GCSFileIO(() -> gcsClient(options, credentials));
                gcs.initialize(internal);
                return gcs;
            }

            @Override
            Map<String, String> planProperties(Map<String, String> options, Map<String, String> session) {
                return rotate(options, session, expiryKey);
            }

            @Override
            Map<String, String> fallbackProperties(Map<String, String> root) {
                return root;
            }

            @Override
            void disableSnapshotRefresh(Map<String, String> properties, boolean scoped) {
                properties.put(GCPProperties.GCS_OAUTH2_REFRESH_CREDENTIALS_ENABLED, "false");
                properties.remove(GCPProperties.GCS_OAUTH2_REFRESH_CREDENTIALS_ENDPOINT);
                properties.remove(GCPProperties.GCS_OAUTH2_TOKEN_EXPIRES_AT);
            }
        };

        final String expiryKey;

        Backend(String expiryKey) {
            this.expiryKey = expiryKey;
        }

        abstract DelegateFileIO createDelegate(Map<String, String> options, Supplier<Map<String, String>> credentials);

        abstract Map<String, String> planProperties(Map<String, String> options, Map<String, String> session);

        abstract Map<String, String> fallbackProperties(Map<String, String> root);

        abstract void disableSnapshotRefresh(Map<String, String> properties, boolean scoped);

        private static S3Client s3Client(Map<String, String> options, Supplier<Map<String, String>> credentials) {
            AwsClientProperties aws = new AwsClientProperties(options);
            HttpClientProperties http = new HttpClientProperties(options);
            S3FileIOProperties storage = new S3FileIOProperties(options);
            // Keep the SDK's default client settings. Replacing FileIO credentials in place closes clients
            // underneath concurrent manifest reads, so resolve the tuple when each request is signed instead.
            return S3Client.builder()
                    .applyMutation(aws::applyClientRegionConfiguration)
                    .applyMutation(aws::applyLegacyMd5Plugin)
                    .applyMutation(http::applyHttpClientConfigurations)
                    .applyMutation(storage::applyEndpointConfigurations)
                    .applyMutation(storage::applyServiceConfigurations)
                    .credentialsProvider(() -> {
                        Map<String, String> session = credentials.get();
                        return AwsSessionCredentials.create(
                                session.get(S3FileIOProperties.ACCESS_KEY_ID),
                                session.get(S3FileIOProperties.SECRET_ACCESS_KEY),
                                session.get(S3FileIOProperties.SESSION_TOKEN));
                    })
                    .applyMutation(storage::applySignerConfiguration)
                    .applyMutation(storage::applyUserAgentConfigurations)
                    .applyMutation(storage::applyRetryConfigurations)
                    .build();
        }

        private static Storage gcsClient(Map<String, String> options, Supplier<Map<String, String>> credentials) {
            GCPProperties gcp = new GCPProperties(options);
            StorageOptions.Builder builder = StorageOptions.newBuilder()
                    .setHeaderProvider(FixedHeaderProvider.create(Map.of("User-agent", GCS_USER_AGENT)))
                    .setCredentials(new Credentials() {
                        @Override
                        public String getAuthenticationType() {
                            return "OAuth2";
                        }

                        @Override
                        public Map<String, List<String>> getRequestMetadata(URI uri) {
                            String token = credentials.get().get(GCPProperties.GCS_OAUTH2_TOKEN);
                            return Map.of("Authorization", List.of("Bearer " + token));
                        }

                        @Override
                        public boolean hasRequestMetadata() {
                            return true;
                        }

                        @Override
                        public boolean hasRequestMetadataOnly() {
                            return true;
                        }

                        @Override
                        public void refresh() {
                            credentials.get();
                        }
                    });
            gcp.projectId().ifPresent(builder::setProjectId);
            gcp.clientLibToken().ifPresent(builder::setClientLibToken);
            gcp.serviceHost().ifPresent(builder::setHost);
            return builder.build().getService();
        }
    }
}
