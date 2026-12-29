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

package org.apache.doris.connector.hudi;

import org.apache.doris.connector.cache.CacheSpec;
import org.apache.doris.connector.cache.CatalogMetaCache;
import org.apache.doris.connector.cache.MetaCache;
import org.apache.doris.connector.cache.MetaCacheDefinition;
import org.apache.doris.connector.cache.MetaCacheSizeEstimate;
import org.apache.doris.connector.cache.ScopePath;

import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.engine.HoodieLocalEngineContext;
import org.apache.hudi.common.model.HoodieFileFormat;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.HoodieTableVersion;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.view.FileSystemViewManager;
import org.apache.hudi.common.table.view.FileSystemViewStorageConfig;
import org.apache.hudi.common.table.view.HoodieTableFileSystemView;
import org.apache.hudi.exception.HoodieIOException;
import org.apache.hudi.metadata.FileSystemBackedTableMetadata;
import org.apache.hudi.metadata.HoodieTableMetadata;
import org.apache.hudi.metadata.HoodieTableMetadataUtil;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.SocketTimeoutException;
import java.nio.channels.ClosedByInterruptException;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;

/** Doris owns view lifetime. Hudi owns partition listings and incremental timeline sync. */
final class HudiFileSystemViewCache {
    private static final Logger LOG = LogManager.getLogger(HudiFileSystemViewCache.class);

    // sync() refreshes the timeline but keeps the client's original file filters.
    private record Key(String db, String table, String path, boolean metadataEnabled,
            int layoutVersion, String timelinePath, HoodieTableVersion tableVersion,
            HoodieFileFormat baseFormat, HoodieFileFormat logFormat, boolean multipleBaseFormats) {
        static Key of(HudiTableHandle handle, HoodieTableMetaClient client, boolean metadataEnabled) {
            HoodieTableConfig table = client.getTableConfig();
            return new Key(handle.getDbName(), handle.getTableName(), handle.getBasePath(), metadataEnabled,
                    client.getTimelineLayoutVersion().getVersion(), client.getTimelinePath().toString(),
                    table.getTableVersion(), table.getBaseFileFormat(), table.getLogFileFormat(),
                    table.isMultipleBaseFileFormatsEnabled());
        }
    }

    private final MetaCache<Key, Entry> views;
    private final FileSystemViewStorageConfig config;

    HudiFileSystemViewCache(CatalogMetaCache owner, HudiCatalogProperties properties) {
        config = properties.getViewConfig();
        // A catalog can explicitly retain a full-sync view or disable retention even with native sync on.
        // With no cache override, preserve the opt-in and the original per-scan default.
        CacheSpec spec = CacheSpec.fromProperties(properties.getRaw(), "hudi", "fs_view",
                CacheSpec.of(config.isIncrementalTimelineSyncEnabled(), 300, 100));
        if (!spec.isCacheEnabled() || spec.getCapacity() < 0 || spec.getTtlSecond() < CacheSpec.CACHE_NO_TTL) {
            views = null;
            return;
        }
        // The view grows after admission. A load-time estimate cannot enforce a byte budget.
        // Don't advertise an enabled cache in catalog_meta_cache_statistics if every lookup bypasses it.
        if (spec.isWeightBounded() || owner.hasEnclosingWeightLimit()) {
            LOG.info("Skipping Hudi filesystem view cache because a byte limit applies");
            views = null;
            return;
        }
        views = owner.create(MetaCacheDefinition.<Key, Entry>builder("hudi-fs-view", spec,
                k -> ScopePath.partitionCollection(k.db(), k.table()))
                .removalListener((k, entry, reason) -> entry.retire())
                .discardListener((k, entry) -> entry.retire())
                .sizeEstimator((k, entry) -> MetaCacheSizeEstimate.incomplete("mutable Hudi filesystem view"))
                .build());
    }

    static Lease acquire(HudiFileSystemViewCache cache, HudiTableHandle handle, HoodieTableMetaClient client) {
        checkInterrupted();
        boolean metadataEnabled = HoodieTableMetadataUtil.isFilesPartitionAvailable(client);
        if (cache != null && cache.views != null && handle.getQueryInstant() == null
                && handle.getBeginInstant() == null && !client.getMetaserverConfig().isMetaserverEnabled()) {
            Lease lease = cache.tryAcquire(Key.of(handle, client, metadataEnabled), client);
            if (lease != null) {
                return lease;
            }
        }
        // An incompatible or busy view must not advance the statement's timeline.
        checkInterrupted();
        HoodieTableFileSystemView local = createFullView(client, metadataEnabled);
        return new Lease(local, local::close);
    }

    static HoodieTableFileSystemView createFullView(HoodieTableMetaClient client, boolean metadataEnabled) {
        // A MOR delta after a pending compaction belongs to its new slice. Hudi's default factory
        // drops pending instants, hiding that slice from the merge even when the delta is committed.
        return FileSystemViewManager.createInMemoryFileSystemViewWithTimeline(
                new HoodieLocalEngineContext(client.getStorageConf()), client,
                HoodieMetadataConfig.newBuilder().enable(metadataEnabled).build(),
                client.getActiveTimeline().getCommitsAndCompactionTimeline().filterCompletedAndCompactionInstants());
    }

    private Lease tryAcquire(Key key, HoodieTableMetaClient client) {
        Entry entry;
        try {
            // Only the elected caller loads synchronously. A concurrent scan has its own frozen
            // client and need not wait for a load that a refresh may already have superseded.
            entry = completedValue(views.getOrLoadFuture(key, k -> create(client, k.metadataEnabled()))
                    .toCompletableFuture());
        } catch (RuntimeException e) {
            // ALTER may retire the cache, or a layout upgrade may reject the frozen layout on reload.
            boolean incompatible = e instanceof IllegalStateException || e instanceof IllegalArgumentException;
            if (!canUsePrivateView(e, incompatible)) {
                throw e;
            }
            LOG.debug("Cannot acquire cached Hudi view, using the statement client", e);
            return null;
        }
        if (entry == null) {
            return null;
        }
        // Never evict a replacement installed by a concurrent refresh.
        return entry.acquire(client, () -> views.observe(key, entry)
                .ifPresent(o -> o.invalidateIfCurrent(() -> true)));
    }

    static <V> V completedValue(CompletableFuture<V> future) {
        // The elected loader throws directly. An exceptional stage belongs to another statement.
        // Check completion first so the result cannot race from pending to failed before getNow.
        return future.isDone() && !future.isCompletedExceptionally() ? future.getNow(null) : null;
    }

    private static void checkInterrupted() {
        if (Thread.currentThread().isInterrupted()) {
            throw new CancellationException("Interrupted while acquiring Hudi filesystem view");
        }
    }

    private static boolean canUsePrivateView(Throwable failure, boolean incompatible) {
        if (Thread.currentThread().isInterrupted()) {
            return false;
        }
        boolean ioFailure = false;
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof InterruptedException || cause instanceof CancellationException
                    || cause instanceof ClosedByInterruptException || cause instanceof Error
                    || (cause instanceof InterruptedIOException && !(cause instanceof SocketTimeoutException))) {
                return false;
            }
            ioFailure |= cause instanceof IOException || cause instanceof HoodieIOException;
        }
        return incompatible || ioFailure;
    }

    private Entry create(HoodieTableMetaClient source, boolean metadataEnabled) {
        // sync() reloads the active timeline. Never mutate the statement's schema/scan client.
        HoodieTableMetaClient client = HoodieTableMetaClient.reload(source);
        // The table may have changed between key construction and this cache miss.
        if (!source.getTableConfig().getProps().equals(client.getTableConfig().getProps())) {
            throw new IllegalStateException("Hudi table properties changed during view creation");
        }
        HoodieLocalEngineContext context = new HoodieLocalEngineContext(client.getStorageConf());
        String path = client.getBasePath().toString();
        HoodieTableMetadata metadata = metadataEnabled && client.getTableConfig().isMetadataTableAvailable()
                ? HoodieTableMetadata.create(context, client.getStorage(),
                        HoodieMetadataConfig.newBuilder().enable(true).build(), path)
                : new FileSystemBackedTableMetadata(context, client.getTableConfig(), client.getStorage(), path);
        // Hudi silently falls back when the advertised files index cannot be opened. reset() does
        // not reopen that index, so let the statement use its own reader and retry on the next miss.
        if (metadataEnabled && metadata instanceof FileSystemBackedTableMetadata) {
            try {
                metadata.close();
            } catch (Exception e) {
                throw new IllegalStateException("Cannot close fallback Hudi metadata reader", e);
            }
            return null;
        }
        HoodieTableFileSystemView view = config.isIncrementalTimelineSyncEnabled()
                ? new HudiIncrementalFileSystemView(metadata, client,
                        client.getActiveTimeline().filterCompletedOrMajorOrMinorCompactionInstants())
                : new HoodieTableFileSystemView(metadata, client,
                        client.getActiveTimeline().getCommitsAndCompactionTimeline()
                                .filterCompletedAndCompactionInstants());
        return new Entry(client, view);
    }

    // Eviction prevents new leases immediately. Existing scans keep the view open until their last close.
    private static final class Entry {
        private final HoodieTableMetaClient client;
        private final HoodieTableFileSystemView view;
        private boolean retired;
        private boolean syncing;
        private int readers;

        Entry(HoodieTableMetaClient client, HoodieTableFileSystemView view) {
            this.client = client;
            this.view = view;
        }

        Lease acquire(HoodieTableMetaClient statement, Runnable invalidate) {
            boolean refresh;
            synchronized (this) {
                if (retired || syncing) {
                    return null;
                }
                // Hudi streams can consult the replacement map during consumption. Only the first
                // reader may sync, and its lease pins that generation until the last stream is done.
                refresh = readers == 0;
                readers++;
                syncing = refresh;
            }
            boolean acquired = false;
            boolean unchanged = false;
            try {
                if (refresh) {
                    try {
                        checkInterrupted();
                        // Even an empty native sync allocates a new timeline retained by newly listed groups.
                        // An explicitly retained full-sync view must still relist on every refresh.
                        unchanged = view instanceof HudiIncrementalFileSystemView && sameTimeline(statement, client);
                        if (!unchanged) {
                            view.sync();
                        }
                        // Native replay can catch an interrupted read and report a successful rebuild.
                        checkInterrupted();
                    } catch (RuntimeException | Error e) {
                        invalidate.run();
                        if (!canUsePrivateView(e, false)) {
                            throw e;
                        }
                        // Only the cached client's extra refresh failed. Let the frozen statement
                        // list its own files. Errors from that read must reach the caller.
                        LOG.warn("Failed to sync cached Hudi view, using the statement client", e);
                        return null;
                    }
                    synchronized (this) {
                        syncing = false;
                    }
                }
                if (!unchanged && !sameTimeline(statement, client)) {
                    return null;
                }
                Lease lease = new Lease(view, this::release);
                acquired = true;
                return lease;
            } finally {
                if (!acquired) {
                    release();
                }
            }
        }

        // A late commit can leave the last requested instant unchanged. Compare the complete active
        // timeline, including pending actions. HoodieInstant.equals omits the completion time.
        private static boolean sameTimeline(HoodieTableMetaClient statement, HoodieTableMetaClient cached) {
            List<HoodieInstant> expected = statement.getActiveTimeline().getInstants();
            List<HoodieInstant> actual = cached.getActiveTimeline().getInstants();
            if (expected.size() != actual.size()) {
                return false;
            }
            for (int i = 0; i < expected.size(); i++) {
                HoodieInstant a = expected.get(i);
                HoodieInstant b = actual.get(i);
                if (!a.equals(b) || !Objects.equals(a.getCompletionTime(), b.getCompletionTime())) {
                    return false;
                }
            }
            return true;
        }

        void retire() {
            synchronized (this) {
                if (retired) {
                    return;
                }
                retired = true;
                if (readers > 0) {
                    return;
                }
            }
            view.close();
        }

        private void release() {
            synchronized (this) {
                if (--readers > 0 || !retired) {
                    return;
                }
            }
            view.close();
        }
    }

    static final class Lease implements AutoCloseable {
        final HoodieTableFileSystemView view;
        private Runnable release;

        private Lease(HoodieTableFileSystemView view, Runnable release) {
            this.view = view;
            this.release = release;
        }

        @Override
        public synchronized void close() {
            if (release != null) {
                Runnable action = release;
                release = null;
                action.run();
            }
        }
    }
}
