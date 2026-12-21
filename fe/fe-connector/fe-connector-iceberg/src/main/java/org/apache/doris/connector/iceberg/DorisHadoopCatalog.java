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

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.LockManager;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.hadoop.HadoopTableOperations;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.util.LockManagers;
import org.apache.iceberg.util.PropertyUtil;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;

/** Serialize Hadoop metadata publication across codecs for all writers using this catalog. */
public final class DorisHadoopCatalog extends HadoopCatalog {
    private static final Logger LOG = LogManager.getLogger(DorisHadoopCatalog.class);

    // Iceberg's default lease heartbeat can outlive release and overwrite the next owner
    // of a reused table key. Hold a strong reference while waiting and through unlock.
    private static final Cache<String, ReentrantLock> LOCAL_LOCKS = Caffeine.newBuilder().weakValues().build();

    private LockManager locks;
    private FileSystem publicationFs;
    private long acquireTimeoutMs;

    @Override
    public void initialize(String name, Map<String, String> properties) {
        // Our table operations own the configured manager. Avoid opening a second distributed client.
        Map<String, String> catalogProperties = new HashMap<>(properties);
        // HadoopCatalog closes its manager on teardown, even on initialization failure. Closing
        // Iceberg's singleton would discard other catalogs' in-flight locks and heartbeats.
        catalogProperties.put(CatalogProperties.LOCK_IMPL, BorrowedLockManager.class.getName());
        super.initialize(name, catalogProperties);
        try {
            // Own one client for key qualification even when Hadoop disables its filesystem cache.
            Path warehouse = new Path(properties.get(CatalogProperties.WAREHOUSE_LOCATION));
            publicationFs = FileSystem.newInstance(warehouse.toUri(), getConf());
            locks = LockManagers.from(properties);
            if (locks == LockManagers.defaultLockManager()) {
                acquireTimeoutMs = PropertyUtil.propertyAsLong(properties, CatalogProperties.LOCK_ACQUIRE_TIMEOUT_MS,
                        CatalogProperties.LOCK_ACQUIRE_TIMEOUT_MS_DEFAULT);
            }
        } catch (IOException | RuntimeException e) {
            try {
                close();
            } catch (IOException closeError) {
                e.addSuppressed(closeError);
            }
            if (e instanceof IOException) {
                throw new UncheckedIOException((IOException) e);
            }
            throw (RuntimeException) e;
        }
    }

    /** Loaded by Iceberg via the no-argument constructor. Only the process owns this manager. */
    public static final class BorrowedLockManager implements LockManager {
        @Override
        public void initialize(Map<String, String> properties) {
        }

        @Override
        public boolean acquire(String key, String owner) {
            return LockManagers.defaultLockManager().acquire(key, owner);
        }

        @Override
        public boolean release(String key, String owner) {
            return LockManagers.defaultLockManager().release(key, owner);
        }

        @Override
        public void close() {
            // The borrowed manager must outlive this catalog.
        }
    }

    private String publicationKey(TableIdentifier id) {
        Path hint = new Path(defaultWarehouseLocation(id), "metadata/version-hint.text");
        Path qualified = publicationFs.makeQualified(hint);
        URI uri = qualified.toUri();
        if ("hdfs".equalsIgnoreCase(uri.getScheme())) {
            // HDFS canonicalizes the default RPC port and knows about logical HA nameservices.
            String service = publicationFs.getCanonicalServiceName();
            if (service != null) {
                return "hdfs://" + service + uri.getRawPath();
            }
        }
        return qualified.toString();
    }

    private <T> T withPublicationLock(TableIdentifier id, Supplier<T> action) {
        String key = publicationKey(id);
        if (locks == LockManagers.defaultLockManager()) {
            ReentrantLock lock = LOCAL_LOCKS.get(key, ignored -> new ReentrantLock());
            try {
                if (!lock.tryLock(acquireTimeoutMs, TimeUnit.MILLISECONDS)) {
                    throw new CommitFailedException("Cannot lock Hadoop metadata for %s", id);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new CommitFailedException(e, "Interrupted locking Hadoop metadata for %s", id);
            }
            try {
                return action.get();
            } finally {
                lock.unlock();
            }
        }
        String owner = UUID.randomUUID().toString();
        if (!locks.acquire(key, owner)) {
            throw new CommitFailedException("Cannot lock Hadoop metadata for %s", id);
        }
        try {
            return action.get();
        } finally {
            // A failed unlock must not turn a published commit into a retryable write.
            try {
                if (!locks.release(key, owner)) {
                    LOG.warn("Could not release Hadoop metadata lock for {}", id);
                }
            } catch (RuntimeException e) {
                LOG.warn("Failed to release Hadoop metadata lock for {}", id, e);
            }
        }
    }

    @Override
    public boolean dropTable(TableIdentifier id, boolean purge) {
        // Deletion can free the entire version namespace while a schema commit is publishing.
        return withPublicationLock(id, () -> super.dropTable(id, purge));
    }

    @Override
    protected TableOperations newTableOps(TableIdentifier id) {
        return new DorisTableOperations(id, super.newTableOps(id).io());
    }

    static boolean sameGeneration(TableMetadata expected, TableMetadata persisted) {
        // Registration can reuse both UUID and version, even when snapshots or properties differ.
        return TableMetadataParser.toJson(expected).equals(TableMetadataParser.toJson(persisted));
    }

    final class DorisTableOperations extends HadoopTableOperations {
        private final TableIdentifier id;

        private DorisTableOperations(TableIdentifier id, FileIO io) {
            super(new Path(defaultWarehouseLocation(id)), io, DorisHadoopCatalog.this.getConf(), locks);
            this.id = id;
        }

        @Override
        public void commit(TableMetadata base, TableMetadata metadata) {
            withPublicationLock(id, () -> {
                // A writer using another codec may have committed while we waited.
                if (base != refresh()) {
                    throw new CommitFailedException("Hadoop metadata advanced for %s", id);
                }
                // Refresh returns the cached object on same-version restores. Check the
                // actual generation inside the publication lock before changing the schema.
                if (base != null && base.currentSchemaId() != metadata.currentSchemaId()
                        && !sameGeneration(base, TableMetadataParser.read(io(), base.metadataFileLocation()))) {
                    throw new CommitFailedException("Hadoop metadata replaced for %s", id);
                }
                super.commit(base, metadata);
                return null;
            });
        }
    }

    @Override
    public void close() throws IOException {
        try (FileSystem owned = publicationFs) {
            if (locks != null && locks != LockManagers.defaultLockManager()) {
                locks.close();
            }
        } catch (Exception e) {
            throw new IOException("Failed to close Hadoop metadata lock manager", e);
        } finally {
            super.close();
        }
    }
}
