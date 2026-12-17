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

import org.apache.hudi.common.config.HoodieCommonConfig;
import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.engine.HoodieLocalEngineContext;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.view.FileSystemViewManager;
import org.apache.hudi.common.table.view.FileSystemViewStorageConfig;
import org.apache.hudi.common.table.view.HoodieTableFileSystemView;
import org.apache.hudi.metadata.HoodieTableMetadata;
import org.apache.hudi.metadata.HoodieTableMetadataUtil;

/** Doris owns view lifetime. Hudi owns partition listings and incremental timeline sync. */
final class HudiFileSystemViewCache {
    private record Key(String db, String table, String path, boolean metadataEnabled) {
    }

    private final MetaCache<Key, Entry> views;
    private final FileSystemViewStorageConfig config;

    HudiFileSystemViewCache(CatalogMetaCache owner, HudiCatalogProperties properties) {
        config = properties.getViewConfig();
        CacheSpec spec = CacheSpec.fromProperties(properties.getRaw(), "hudi", "fs_view",
                CacheSpec.of(true, 300, 100));
        if (!config.isIncrementalTimelineSyncEnabled() || !spec.isCacheEnabled()) {
            views = null;
            return;
        }
        views = owner.create(MetaCacheDefinition.<Key, Entry>builder("hudi-fs-view", spec,
                k -> ScopePath.table(k.db(), k.table()))
                .removalListener((k, entry, reason) -> entry.retire())
                .discardListener((k, entry) -> entry.retire())
                .sizeEstimator((k, entry) -> MetaCacheSizeEstimate.incomplete("mutable Hudi filesystem view"))
                .build());
    }

    static Lease acquire(HudiFileSystemViewCache cache, HudiTableHandle handle, HoodieTableMetaClient client) {
        boolean metadataEnabled = HoodieTableMetadataUtil.isFilesPartitionAvailable(client);
        // A live view grows after admission. A load-time estimate cannot enforce a byte budget.
        if (cache != null && cache.views != null && !cache.views.isWeightBounded()
                && handle.getQueryInstant() == null && handle.getBeginInstant() == null) {
            Key key = new Key(handle.getDbName(), handle.getTableName(), handle.getBasePath(), metadataEnabled);
            Entry entry = cache.views.get(key, k -> new Entry(cache.create(client, metadataEnabled)));
            Lease lease = entry.acquire();
            if (lease != null) {
                try {
                    lease.view.sync();
                    return lease;
                } catch (RuntimeException | Error e) {
                    // Do not reuse a partially synchronized view or evict its replacement.
                    try (lease) {
                        cache.views.observe(key, entry).ifPresent(o -> o.invalidateIfCurrent(() -> true));
                    }
                    throw e;
                }
            }
            // Refresh or eviction won the race before the lease was pinned.
        }
        HoodieMetadataConfig metadata = HoodieMetadataConfig.newBuilder().enable(metadataEnabled).build();
        HoodieTableFileSystemView local = FileSystemViewManager.createInMemoryFileSystemView(
                new HoodieLocalEngineContext(client.getStorageConf()), client, metadata);
        return new Lease(local, local::close);
    }

    private HoodieTableFileSystemView create(HoodieTableMetaClient source, boolean metadataEnabled) {
        // sync() reloads the active timeline. Never mutate the statement's schema/scan client.
        HoodieTableMetaClient client = HoodieTableMetaClient.reload(source);
        HoodieMetadataConfig metadata = HoodieMetadataConfig.newBuilder().enable(metadataEnabled).build();
        HoodieLocalEngineContext ctx = new HoodieLocalEngineContext(client.getStorageConf());
        FileSystemViewManager manager = FileSystemViewManager.createViewManager(ctx, metadata, config,
                HoodieCommonConfig.newBuilder().build(),
                c -> HoodieTableMetadata.create(ctx, c.getStorage(), metadata, c.getBasePath().toString()));
        return (HoodieTableFileSystemView) manager.getFileSystemView(client);
    }

    // Eviction prevents new leases immediately. Existing scans keep the view open until their last close.
    private static final class Entry {
        private final HoodieTableFileSystemView view;
        private boolean retired;
        private int readers;

        Entry(HoodieTableFileSystemView view) {
            this.view = view;
        }

        synchronized Lease acquire() {
            if (retired) {
                return null;
            }
            readers++;
            return new Lease(view, this::release);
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
