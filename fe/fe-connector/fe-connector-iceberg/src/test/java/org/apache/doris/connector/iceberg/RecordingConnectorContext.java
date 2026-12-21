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

import org.apache.doris.connector.spi.Connector;
import org.apache.doris.connector.spi.ConnectorBrokerAddress;
import org.apache.doris.connector.spi.ConnectorContext;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorStorageContext;
import org.apache.doris.connector.spi.ConnectorTaskScheduler;
import org.apache.doris.connector.spi.ResolvedStorage;
import org.apache.doris.filesystem.FileSystem;
import org.apache.doris.filesystem.properties.StorageProperties;
import org.apache.doris.thrift.TFileType;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RunnableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.UnaryOperator;

/**
 * Hand-written {@link ConnectorContext} test double (no Mockito), adapted verbatim from the paimon
 * connector's {@code RecordingConnectorContext}.
 *
 * <p>{@link IcebergConnectorMetadata} takes a context (ctor {@code (IcebergCatalogOps, Map,
 * ConnectorContext)}) and wraps every remote read in {@link #executeAuthenticated}; the read tests use
 * this double to assert one wrap per op via {@link #authCount}, and that {@link #getStorageProperties}
 * is threaded through. When {@link #failAuth} is set,
 * {@link #executeAuthenticated} throws WITHOUT invoking the task, which proves the seam call sits INSIDE
 * the authenticator.
 */
final class RecordingConnectorContext implements ConnectorContext, ConnectorStorageContext {
    Map<String, String> connectorConfig = Collections.emptyMap();
    boolean nativeFileEncryptionSupported;

    @Override
    public Map<String, String> getConnectorConfig() {
        return connectorConfig;
    }

    @Override
    public boolean supportsNativeFileEncryption() {
        return nativeFileEncryptionSupported;
    }

    // Storage services moved onto ConnectorStorageContext; this double implements both halves and hands
    // itself back, so its overrides below are the ones the connector reaches. Forgetting this getter would
    // silently give the connector NOOP and make those overrides dead code.
    @Override
    public ConnectorStorageContext getStorageContext() {
        return this;
    }

    final AtomicInteger metadataSubmissions = new AtomicInteger();

    @Override
    public <T> RunnableFuture<T> submitMetadataTask(Callable<T> task) {
        metadataSubmissions.incrementAndGet();
        return new FutureTask<>(task);
    }

    @Override
    public ConnectorTaskScheduler getMetadataTaskScheduler(ConnectorSession session) {
        ConnectorTaskScheduler delegate = ConnectorContext.super.getMetadataTaskScheduler(session);
        return new ConnectorTaskScheduler() {
            @Override
            public boolean tryExecute(Runnable task, java.util.function.Consumer<Throwable> onFailure,
                    Runnable onSpace) {
                metadataSubmissions.incrementAndGet();
                return delegate.tryExecute(task, onFailure, onSpace);
            }

            @Override
            public void removeSpaceListener(Runnable onSpace) {
                delegate.removeSpaceListener(onSpace);
            }

            @Override
            public void execute(Runnable task) {
                delegate.execute(task);
            }
        };
    }

    int authCount;
    boolean failAuth;
    /** Runs when a task has finished but {@link #executeAuthenticated} has not left its scope yet, so a test can
     * see what the task did inside the scope. */
    Runnable beforeScopeExit;

    /** Storage properties the fake returns from {@link #getStorageProperties()} — the typed fe-filesystem
     * seam both the scan and (design S3) the write path derive their BE-canonical static creds from via
     * {@code sp.toBackendProperties().toMap()} (default: none). */
    List<StorageProperties> storageProperties = Collections.emptyList();
    ResolvedStorage resolvedStorage;
    String resolvedLocation;

    @Override
    public Optional<ResolvedStorage> resolveStorage(String location) {
        resolvedLocation = location;
        return Optional.ofNullable(resolvedStorage);
    }

    @Override
    public boolean hasMultipleObjectStores() {
        return resolvedStorage != null;
    }


    /** BE-canonical vended creds the fake returns from {@link #vendStorageCredentials} for a NON-EMPTY token
     * (an empty/null token -> empty result, mirroring {@code DefaultConnectorContext} — so a test can prove the
     * catalog-flag GATE end-to-end: flag off -> empty token -> no vended {@code location.*}). */
    Map<String, String> vendedBeProps = Collections.emptyMap();

    /** Raw URIs the connector routed through {@link #normalizeStorageUri} (data/delete-path normalization). */
    final List<String> normalizedUris = new ArrayList<>();
    /** Number of times the connector invoked {@link #normalizeStorageUri} (1- or 2-arg). */
    int normalizeCount;
    /** Number of times the connector built a scan-scoped normalizer via {@link #newStorageUriNormalizer}
     * (should be once per scan — the perf hoist guard). */
    int newNormalizerCount;
    /** The vended token the connector passed to the most recent 2-arg {@link #normalizeStorageUri} (T09). */
    Map<String, String> lastVendedToken;
    Map<String, String> lastCredentialRequest;

    /** BE file type the fake returns from {@link #getBackendFileType} (T06 iceberg write sink). */
    TFileType backendFileType = TFileType.FILE_S3;
    /** The vended token the connector passed to the most recent {@link #getBackendFileType}. */
    Map<String, String> lastFileTypeVendedToken;

    /** Broker addresses the fake returns from {@link #getBrokerAddresses()} (broker write sink). Default none,
     * so a FILE_BROKER write fails loud ("No alive broker.") unless a test populates it. */
    List<ConnectorBrokerAddress> brokerAddresses = Collections.emptyList();

    @Override
    public String getCatalogName() {
        return "test";
    }

    @Override
    public String getBackendFileType(String rawUri, Map<String, String> vendedToken) {
        lastFileTypeVendedToken = vendedToken;
        return backendFileType.name();
    }

    @Override
    public List<ConnectorBrokerAddress> getBrokerAddresses() {
        return brokerAddresses;
    }

    @Override
    public String normalizeStorageUri(String rawUri) {
        // The 1-arg form folds to the 2-arg with no token (mirrors DefaultConnectorContext), so every caller
        // path records identically.
        return normalizeStorageUri(rawUri, null);
    }

    @Override
    public String normalizeStorageUri(String rawUri, Map<String, String> vendedToken) {
        normalizedUris.add(rawUri);
        normalizeCount++;
        lastVendedToken = vendedToken;
        // Canonicalize the scheme the way DefaultConnectorContext does for native paths (oss/cos/obs/s3a ->
        // s3), so a test can prove the connector routes data/delete paths through this seam AND (2-arg) that
        // the per-table vended token is threaded to each. Identity for already-canonical s3:// paths.
        return rawUri == null ? null : rawUri.replaceFirst("^(oss|cos|obs|s3a)://", "s3://");
    }

    @Override
    public UnaryOperator<String> newStorageUriNormalizer(Map<String, String> vendedToken) {
        // Count the once-per-scan derivation (the perf hoist) but still record each per-URI normalize by
        // delegating every apply back to the recording normalizeStorageUri — so existing recording assertions
        // (normalizedUris / normalizeCount / lastVendedToken) keep firing, while newNormalizerCount proves the
        // token->config derivation is entered once per scan, not once per file.
        newNormalizerCount++;
        return rawUri -> normalizeStorageUri(rawUri, vendedToken);
    }

    @Override
    public List<StorageProperties> getStorageProperties() {
        return storageProperties;
    }

    @Override
    public Map<String, String> vendStorageCredentials(Map<String, String> rawVendedCredentials) {
        // Mirror DefaultConnectorContext: an empty/null token yields no overlay; a non-empty token yields the
        // configured BE-canonical creds. The real normalization (StorageProperties.createAll ->
        // getBackendPropertiesFromStorageMap) is covered by fe-core's DefaultConnectorContext tests.
        lastCredentialRequest = rawVendedCredentials;
        return (rawVendedCredentials == null || rawVendedCredentials.isEmpty())
                ? Collections.emptyMap() : vendedBeProps;
    }

    /** The type the wrapper forwarded to {@link #createSiblingConnector} (proves the decorator delegates it). */
    String lastSiblingType;
    /** The properties the wrapper forwarded to {@link #createSiblingConnector}. */
    Map<String, String> lastSiblingProps;

    @Override
    public Connector createSiblingConnector(String catalogType, Map<String, String> properties) {
        lastSiblingType = catalogType;
        lastSiblingProps = properties;
        return null;
    }

    @Override
    public long getCatalogId() {
        return 0;
    }

    @Override
    public <T> T executeAuthenticated(Callable<T> task) throws Exception {
        authCount++;
        if (failAuth) {
            // Deliberately do NOT call task -> the wrapped seam call must not run.
            throw new RuntimeException("auth failed");
        }
        T result = task.call();
        if (beforeScopeExit != null) {
            beforeScopeExit.run();
        }
        return result;
    }

    /** Locations the connector asked the engine to clean (B1 managed-location cleanup). */
    final List<String> cleanedLocations = new ArrayList<>();
    /** The child-dirs arg paired with each {@link #cleanedLocations} entry (same index). */
    final List<List<String>> cleanedChildDirs = new ArrayList<>();

    @Override
    public void cleanupEmptyManagedLocation(String location, List<String> tableChildDirs) {
        cleanedLocations.add(location);
        cleanedChildDirs.add(tableChildDirs);
    }

    // A distinguishable, non-null engine filesystem. The SPI default for getFileSystem is null, so a
    // decorator that forgets to forward it hands the connector null instead of this instance.
    final FileSystem engineFileSystem = (FileSystem) java.lang.reflect.Proxy.newProxyInstance(
            RecordingConnectorContext.class.getClassLoader(), new Class<?>[] {FileSystem.class},
            (proxy, method, args) -> null);

    @Override
    public FileSystem getFileSystem(ConnectorSession session) {
        return engineFileSystem;
    }

}
