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

import com.google.api.gax.rpc.FixedHeaderProvider;
import com.google.auth.Credentials;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageOptions;
import com.google.common.collect.Iterables;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.EnvironmentContext;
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

import java.net.URI;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/** A table-owned GCS client with per-request OAuth2 tokens. Paths outside its scope keep the SDK's routing. */
final class VendedGcsFileIO implements DelegateFileIO {
    private static final String USER_AGENT = "gcsfileio/" + EnvironmentContext.get();

    private final DelegateFileIO original;
    private final String prefix;
    private final Map<String, String> options;
    private final GCSFileIO gcs;
    private final Supplier<Map<String, String>> credentials;
    // Manifest tasks share one SDK template per session. Keep it open until all serializers release the table.
    private final Map<Map<String, String>, FileIO> snapshots = new IdentityHashMap<>();

    VendedGcsFileIO(DelegateFileIO original, String prefix, Map<String, String> options,
            Supplier<Map<String, String>> credentials) {
        this.original = original;
        this.prefix = prefix;
        this.options = Map.copyOf(options);
        this.credentials = credentials;
        Map<String, String> internal = new HashMap<>(options);
        // Disable analytics-core and SDK background refresh so every request signs with our shared token source.
        internal.put(GCPProperties.GCS_ANALYTICS_CORE_ENABLED, "false");
        internal.put(GCPProperties.GCS_OAUTH2_REFRESH_CREDENTIALS_ENABLED, "false");
        internal.remove(GCPProperties.GCS_OAUTH2_REFRESH_CREDENTIALS_ENDPOINT);
        internal.remove(GCPProperties.GCS_OAUTH2_TOKEN_EXPIRES_AT);
        this.gcs = new GCSFileIO(() -> client(options));
        gcs.initialize(internal);
    }

    private Storage client(Map<String, String> props) {
        GCPProperties gcp = new GCPProperties(props);
        StorageOptions.Builder builder = StorageOptions.newBuilder()
                .setHeaderProvider(FixedHeaderProvider.create(Map.of("User-agent", USER_AGENT)))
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

    Map<String, String> propertiesFor(String location) {
        // A config-only session may also cover a separate data root that the renewal does not cover.
        if (IcebergVendedCredentials.covers(prefix, location)) {
            return currentProperties();
        }
        return original.properties();
    }

    Map<String, String> currentProperties() {
        return rotate(options, credentials.get());
    }

    private static Map<String, String> rotate(Map<String, String> base, Map<String, String> session) {
        Map<String, String> current = new HashMap<>(base);
        current.remove(GCPProperties.GCS_OAUTH2_TOKEN_EXPIRES_AT);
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
        stripRefreshAndCatalogSecrets(root);
        List<StorageCredential> scopes = ((SupportsStorageCredentials) original).credentials();
        Map<String, String> scoped = rotate(scopes.isEmpty() ? Map.of() : scopes.get(0).config(), session);
        // Disable SDK refresh on detached snapshots so BE never starts a background refresh timer.
        stripRefreshAndCatalogSecrets(scoped);
        String directory = prefix.endsWith("/") ? prefix : prefix + "/";
        return CatalogUtil.loadFileIO(original.getClass().getName(), root, conf,
                List.of(StorageCredential.create(directory, scoped)));
    }

    private static void stripRefreshAndCatalogSecrets(Map<String, String> properties) {
        properties.put(GCPProperties.GCS_OAUTH2_REFRESH_CREDENTIALS_ENABLED, "false");
        properties.remove(GCPProperties.GCS_OAUTH2_REFRESH_CREDENTIALS_ENDPOINT);
        properties.remove(GCPProperties.GCS_OAUTH2_TOKEN_EXPIRES_AT);
        properties.remove(OAuth2Properties.TOKEN);
        properties.remove(OAuth2Properties.CREDENTIAL);
    }

    private DelegateFileIO io(String path) {
        return IcebergVendedCredentials.covers(prefix, path) ? gcs : original;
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
            gcs.close();
        } finally {
            original.close();
        }
    }
}
