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
import org.apache.doris.connector.cache.JvmSizeUtils;
import org.apache.doris.connector.cache.MetaCache;
import org.apache.doris.connector.cache.MetaCacheDefinition;
import org.apache.doris.connector.cache.MetaCacheSizeEstimate;
import org.apache.doris.connector.cache.ScopePath;

import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.engine.HoodieLocalEngineContext;
import org.apache.hudi.common.model.FileSlice;
import org.apache.hudi.common.model.HoodieBaseFile;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.table.view.FileSystemViewManager;
import org.apache.hudi.common.table.view.HoodieTableFileSystemView;
import org.apache.hudi.metadata.HoodieTableMetadataUtil;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;

/**
 * Cache only the immutable output of Hudi's partition view. Readers and metadata clients belong
 * to a scan; schema IDs, storage URI normalization and JNI parameters are resolved by each caller.
 */
final class HudiFileSystemViewCache {
    private static final long DEFAULT_MAX_BYTES = 64L * 1024 * 1024;
    private final MetaCache<Key, List<Slice>> partitions;

    HudiFileSystemViewCache(CatalogMetaCache owner, Map<String, String> properties) {
        CacheSpec spec = CacheSpec.fromProperties(properties, "hudi", "fs_view", CacheSpec.of(true, 300, 10000));
        partitions = owner.create(MetaCacheDefinition.<Key, List<Slice>>builder("hudi-fs-view",
                CacheSpec.ofWeight(spec.isEnable(), spec.getTtlSecond(), spec.getCapacity(),
                        spec.getMaxWeight().orElse(DEFAULT_MAX_BYTES)),
                key -> ScopePath.partition(key.db(), key.table(), key.partition()))
                .sizeEstimator(HudiFileSystemViewCache::estimate)
                .build());
    }

    private record Key(String db, String table, String basePath, String partition, String instant,
            String timeline, boolean baseFilesOnly) {
    }

    record Slice(String path, long length, List<String> logs) {
        static Slice from(FileSlice slice) {
            HoodieBaseFile base = slice.getBaseFile().orElse(null);
            return new Slice(base == null ? "" : base.getPath(), base == null ? 0L : base.getFileSize(),
                    slice.getLogFiles().map(log -> log.getPath().toString()).toList());
        }
    }

    private static MetaCacheSizeEstimate estimate(Key key, List<Slice> slices) {
        long bytes = JvmSizeUtils.instanceSize(Key.class) + JvmSizeUtils.stringSize(key.db())
                + JvmSizeUtils.stringSize(key.table()) + JvmSizeUtils.stringSize(key.basePath())
                + JvmSizeUtils.stringSize(key.partition()) + JvmSizeUtils.stringSize(key.instant())
                + JvmSizeUtils.stringSize(key.timeline()) + JvmSizeUtils.arrayListSize(slices.size());
        for (Slice slice : slices) {
            bytes += JvmSizeUtils.instanceSize(Slice.class) + JvmSizeUtils.stringSize(slice.path())
                    + JvmSizeUtils.arrayListSize(slice.logs().size());
            for (String log : slice.logs()) {
                bytes += JvmSizeUtils.stringSize(log);
            }
        }
        return MetaCacheSizeEstimate.complete(bytes);
    }

    // A late completion can change files without advancing the latest requested time. Hudi's
    // timeline hash includes requested times, actions and states but omits completion times.
    static String fingerprint(HoodieTimeline timeline) {
        MessageDigest digest;
        try {
            digest = MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
        digest.update(timeline.getTimelineHash().getBytes(StandardCharsets.UTF_8));
        for (HoodieInstant instant : timeline.getInstants()) {
            if (!instant.isCompleted() || instant.getCompletionTime() == null) {
                return null;
            }
            digest.update((byte) 0);
            digest.update(instant.getCompletionTime().getBytes(StandardCharsets.UTF_8));
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    /** One planning invocation. Open at most one view, and only when a partition misses. */
    static final class Listing implements AutoCloseable {
        private final HudiFileSystemViewCache cache;
        private final HoodieTableMetaClient client;
        private final HudiTableHandle handle;
        private final String instant;
        private final boolean baseFilesOnly;
        private final String timeline;
        private HoodieTableFileSystemView view;

        Listing(HudiFileSystemViewCache cache, HoodieTableMetaClient client, HudiTableHandle handle,
                String instant, boolean baseFilesOnly) {
            this.cache = cache;
            this.client = client;
            this.handle = handle;
            this.instant = instant;
            this.baseFilesOnly = baseFilesOnly;
            // Leave time travel and incremental fallback on their original per-scan path.
            this.timeline = cache != null && cache.partitions.isEnabled()
                    && handle.getQueryInstant() == null && handle.getBeginInstant() == null
                    ? fingerprint(client.getActiveTimeline()) : null;
        }

        List<Slice> files(String partition) {
            if (timeline == null) {
                return load(partition);
            }
            Key key = new Key(handle.getDbName(), handle.getTableName(), handle.getBasePath(),
                    partition, instant, timeline, baseFilesOnly);
            return cache.partitions.get(key, ignored -> load(partition));
        }

        private List<Slice> load(String partition) {
            if (view == null) {
                HoodieMetadataConfig config = HoodieMetadataConfig.newBuilder()
                        .enable(HoodieTableMetadataUtil.isFilesPartitionAvailable(client)).build();
                view = FileSystemViewManager.createInMemoryFileSystemView(
                        new HoodieLocalEngineContext(client.getStorageConf()), client, config);
            }
            if (baseFilesOnly) {
                return view.getLatestBaseFilesBeforeOrOn(partition, instant)
                        .map(file -> new Slice(file.getPath(), file.getFileSize(), List.of())).toList();
            }
            return view.getLatestMergedFileSlicesBeforeOrOn(partition, instant).map(Slice::from).toList();
        }

        @Override
        public void close() {
            if (view != null) {
                view.close();
            }
        }
    }
}
