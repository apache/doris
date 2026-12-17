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

package org.apache.doris.datasource.hudi;

import org.apache.doris.common.security.authentication.ExecutionAuthenticator;
import org.apache.doris.common.util.Util;
import org.apache.doris.datasource.CacheException;
import org.apache.doris.datasource.CatalogIf;
import org.apache.doris.datasource.ExternalCatalog;
import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.datasource.NameMapping;
import org.apache.doris.datasource.SchemaCacheValue;
import org.apache.doris.datasource.TablePartitionValues;
import org.apache.doris.datasource.hive.HMSExternalCatalog;
import org.apache.doris.datasource.hive.HMSExternalTable;
import org.apache.doris.datasource.hive.HiveMetaStoreClientHelper;
import org.apache.doris.datasource.metacache.AbstractExternalMetaCache;
import org.apache.doris.datasource.metacache.ExternalMetaCacheBudgetManager;
import org.apache.doris.datasource.metacache.MetaCacheEntry;
import org.apache.doris.datasource.metacache.MetaCacheEntryDef;
import org.apache.doris.datasource.metacache.MetaCacheEntryInvalidation;

import com.google.common.annotations.VisibleForTesting;
import org.apache.hadoop.hive.common.FileUtils;
import org.apache.hudi.common.config.HoodieCommonConfig;
import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.engine.HoodieLocalEngineContext;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.table.view.FileSystemViewManager;
import org.apache.hudi.common.table.view.FileSystemViewStorageConfig;
import org.apache.hudi.common.table.view.FileSystemViewStorageType;
import org.apache.hudi.common.table.view.HoodieTableFileSystemView;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.metadata.HoodieTableMetadata;
import org.apache.hudi.storage.hadoop.HadoopStorageConfiguration;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ExecutorService;
import java.util.stream.Collectors;

/**
 * Hudi engine implementation of {@link AbstractExternalMetaCache}.
 *
 * <p>Registered entries:
 * <ul>
 *   <li>{@code partition}: partition metadata keyed by table identity + snapshot timestamp + mode</li>
 *   <li>{@code fs_view}: {@link HoodieTableFileSystemView} keyed by {@link NameMapping}</li>
 *   <li>{@code meta_client}: {@link HoodieTableMetaClient} keyed by {@link NameMapping}</li>
 *   <li>{@code schema}: Hudi schema cache keyed by table identity + timestamp</li>
 * </ul>
 *
 * <p>Invalidation behavior:
 * <ul>
 *   <li>db/table invalidation clears all four entries for matching keys</li>
 *   <li>partition-level invalidation currently falls back to table-level invalidation</li>
 * </ul>
 */
public class HudiExternalMetaCache extends AbstractExternalMetaCache {
    private static final Logger LOG = LogManager.getLogger(HudiExternalMetaCache.class);

    public static final String ENGINE = "hudi";
    public static final String INCREMENTAL_SYNC = FileSystemViewStorageConfig.INCREMENTAL_TIMELINE_SYNC_ENABLE.key();
    public static final String ENTRY_PARTITION = "partition";
    public static final String ENTRY_FS_VIEW = "fs_view";
    public static final String ENTRY_META_CLIENT = "meta_client";
    public static final String ENTRY_SCHEMA = "schema";

    private final EntryHandle<HudiPartitionCacheKey, TablePartitionValues> partitionEntry;
    private final EntryHandle<HudiFsViewCacheKey, HudiFsViewCacheValue> fsViewEntry;
    private final EntryHandle<HudiMetaClientCacheKey, HoodieTableMetaClient> metaClientEntry;
    private final EntryHandle<HudiSchemaCacheKey, SchemaCacheValue> schemaEntry;

    public HudiExternalMetaCache(ExecutorService refreshExecutor) {
        this(refreshExecutor, new ExternalMetaCacheBudgetManager(java.util.OptionalLong.empty()));
    }

    public HudiExternalMetaCache(ExecutorService refreshExecutor, ExternalMetaCacheBudgetManager budgetManager) {
        super(ENGINE, refreshExecutor, budgetManager);
        partitionEntry = registerEntry(MetaCacheEntryDef.of(ENTRY_PARTITION, HudiPartitionCacheKey.class,
                TablePartitionValues.class, this::loadPartitionValuesCacheValue, defaultEntryCacheSpec(),
                MetaCacheEntryInvalidation.forNameMapping(HudiPartitionCacheKey::getNameMapping)));
        fsViewEntry = registerEntry(MetaCacheEntryDef.of(ENTRY_FS_VIEW, HudiFsViewCacheKey.class,
                HudiFsViewCacheValue.class, this::createFsView, defaultEntryCacheSpec(),
                false, MetaCacheEntryInvalidation.forNameMapping(HudiFsViewCacheKey::getNameMapping))
                .withRemovalListener(value -> {
                    value.releaseCacheReference();
                    return Boolean.TRUE;
                }, (key, token) -> { /* retire already done in extractor */ })
                .withStrongValues());
        metaClientEntry = registerEntry(MetaCacheEntryDef.of(ENTRY_META_CLIENT, HudiMetaClientCacheKey.class,
                HoodieTableMetaClient.class, this::createHoodieTableMetaClient, defaultEntryCacheSpec(),
                MetaCacheEntryInvalidation.forNameMapping(HudiMetaClientCacheKey::getNameMapping)));
        // Schema values are keyed by an immutable (table, timestamp) pair, so a timed refresh
        // can never observe new content; misses load on demand.
        schemaEntry = registerEntry(MetaCacheEntryDef.of(ENTRY_SCHEMA, HudiSchemaCacheKey.class,
                SchemaCacheValue.class, this::loadSchemaCacheValue, defaultSchemaCacheSpec(), false,
                MetaCacheEntryInvalidation.forNameMapping(HudiSchemaCacheKey::getNameMapping)));
    }

    public HoodieTableMetaClient getHoodieTableMetaClient(NameMapping nameMapping) {
        return metaClientEntry.get(nameMapping.getCtlId()).get(HudiMetaClientCacheKey.of(nameMapping));
    }

    public synchronized FsViewGeneration captureFsViewGeneration(long catalogId) {
        return new FsViewGeneration(catalogId, fsViewEntry.get(catalogId));
    }

    /** Resolve and pin the exact fs-view generation without running the blocking remote sync. */
    private HudiFsViewCacheValue.Lease acquireFsView(
            FsViewGeneration generation, NameMapping nameMapping) {
        HudiFsViewCacheKey key = HudiFsViewCacheKey.of(nameMapping);
        while (true) {
            synchronized (this) {
                if (fsViewEntry.getIfInitialized(generation.catalogId) != generation.entry) {
                    throw new IllegalStateException(
                            "Hudi catalog runtime changed before filesystem-view acquisition");
                }
            }
            HudiFsViewCacheValue value = generation.entry.get(key);
            afterFsViewLoadForTest(generation, key, value);
            HudiFsViewCacheValue.Lease lease;
            boolean staleGeneration;
            synchronized (this) {
                staleGeneration = fsViewEntry.getIfInitialized(generation.catalogId) != generation.entry;
                lease = staleGeneration ? null : value.tryAcquire();
            }
            if (staleGeneration) {
                value.retire();
                throw new IllegalStateException(
                        "Hudi catalog runtime changed before filesystem-view acquisition");
            }
            if (generation.entry.peekIfPresent(key) != value) {
                // Disabled, closed, rejected, and invalidation-suppressed loads have no cache owner.
                value.releaseCacheReference();
            }
            value.releaseLoaderReference();
            if (lease != null) {
                return lease;
            }
        }
    }

    /**
     * Run the potentially blocking remote timeline sync for an already acquired lease. Callers
     * publish a cancellable owner before invoking this, so a stalled sync can be signalled and the
     * lease is released only from the terminal path that owns it.
     */
    private static void synchronizeFsView(
            HudiFsViewCacheValue.Lease lease, ExecutionAuthenticator authenticator) {
        try {
            // The lease pins the exact view after the cache-generation handoff, so reset may
            // retire the entry while remote timeline I/O runs outside every lifecycle monitor.
            authenticator.execute(() -> {
                lease.get().sync();
                return null;
            });
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new RuntimeException("Failed to synchronize Hudi filesystem view", e);
        }
    }

    private HudiFsViewCacheValue.Lease getFsView(
            FsViewGeneration generation, NameMapping nameMapping, ExecutionAuthenticator authenticator) {
        HudiFsViewCacheValue.Lease lease = acquireFsView(generation, nameMapping);
        try {
            synchronizeFsView(lease, authenticator);
            return lease;
        } catch (RuntimeException e) {
            lease.close();
            throw e;
        }
    }

    @VisibleForTesting
    void afterFsViewLoadForTest(FsViewGeneration generation, HudiFsViewCacheKey key,
            HudiFsViewCacheValue value) {
    }

    /** A reference to one exact catalog cache generation. */
    public final class FsViewGeneration {
        private final long catalogId;
        private final MetaCacheEntry<HudiFsViewCacheKey, HudiFsViewCacheValue> entry;

        private FsViewGeneration(long catalogId,
                MetaCacheEntry<HudiFsViewCacheKey, HudiFsViewCacheValue> entry) {
            this.catalogId = catalogId;
            this.entry = entry;
        }

        /** Pin the exact fs-view generation without running the blocking remote sync. */
        public HudiFsViewCacheValue.Lease acquireFsView(NameMapping nameMapping) {
            return HudiExternalMetaCache.this.acquireFsView(this, nameMapping);
        }

        /** Run the blocking remote timeline sync for an already acquired lease. */
        public void synchronizeFsView(
                HudiFsViewCacheValue.Lease lease, ExecutionAuthenticator authenticator) {
            HudiExternalMetaCache.synchronizeFsView(lease, authenticator);
        }

        public HudiFsViewCacheValue.Lease getFsView(
                NameMapping nameMapping, ExecutionAuthenticator authenticator) {
            return HudiExternalMetaCache.this.getFsView(this, nameMapping, authenticator);
        }
    }

    public HudiSchemaCacheValue getHudiSchemaCacheValue(NameMapping nameMapping, long timestamp) {
        SchemaCacheValue schemaCacheValue = schemaEntry.get(nameMapping.getCtlId())
                .get(new HudiSchemaCacheKey(nameMapping, timestamp));
        return (HudiSchemaCacheValue) schemaCacheValue;
    }

    public TablePartitionValues getSnapshotPartitionValues(HMSExternalTable table,
            String timestamp, boolean useHiveSyncPartition) {
        return partitionEntry.get(table.getCatalog().getId()).get(
                HudiPartitionCacheKey.of(table.getOrBuildNameMapping(), Long.parseLong(timestamp),
                        useHiveSyncPartition));
    }

    public TablePartitionValues getPartitionValues(HMSExternalTable table, boolean useHiveSyncPartition)
            throws CacheException {
        HoodieTableMetaClient tableMetaClient = getHoodieTableMetaClient(table.getOrBuildNameMapping());
        TablePartitionValues emptyPartitionValues = new TablePartitionValues();
        Option<String[]> partitionColumns = tableMetaClient.getTableConfig().getPartitionFields();
        if (!partitionColumns.isPresent() || partitionColumns.get().length == 0) {
            return emptyPartitionValues;
        }
        HoodieTimeline timeline = tableMetaClient.getCommitsAndCompactionTimeline().filterCompletedInstants();
        Option<HoodieInstant> lastInstant = timeline.lastInstant();
        if (!lastInstant.isPresent()) {
            return emptyPartitionValues;
        }
        long lastTimestamp = Long.parseLong(lastInstant.get().requestedTime());
        return partitionEntry.get(table.getCatalog().getId()).get(
                HudiPartitionCacheKey.of(table.getOrBuildNameMapping(), lastTimestamp, useHiveSyncPartition));
    }

    protected HudiFsViewCacheValue createFsView(HudiFsViewCacheKey key) {
        HoodieTableMetaClient tableMetaClient = metaClientEntry.get(key.getNameMapping().getCtlId())
                .get(HudiMetaClientCacheKey.of(key.getNameMapping()));
        CatalogIf<?> catalog = getCatalog(key.getNameMapping().getCtlId());
        String setting = catalog == null ? null : catalog.getProperties().get(INCREMENTAL_SYNC);
        return new HudiFsViewCacheValue(createFileSystemView(tableMetaClient, setting));
    }

    @VisibleForTesting
    static HoodieTableFileSystemView createFileSystemView(HoodieTableMetaClient tableMetaClient, String setting) {
        HoodieMetadataConfig metadataConfig = HoodieMetadataConfig.newBuilder().build();
        HoodieLocalEngineContext ctx = new HoodieLocalEngineContext(tableMetaClient.getStorageConf());
        // Only forward this option. Other view properties could change the storage type or reader lifetime.
        Properties options = new Properties();
        if (setting != null) {
            options.setProperty(INCREMENTAL_SYNC, setting);
        }
        FileSystemViewStorageConfig viewConfig = FileSystemViewStorageConfig.newBuilder()
                .fromProperties(options)
                .withStorageType(FileSystemViewStorageType.MEMORY)
                .build();
        if (!viewConfig.isIncrementalTimelineSyncEnabled()) {
            return FileSystemViewManager.createInMemoryFileSystemView(ctx, tableMetaClient, metadataConfig);
        }
        // The shortcut above always disables incremental sync in Hudi 1.0.2.
        // Preserve the original metadata reader policy. Only the view escapes this factory,
        // and the existing cache lease owns its lifetime.
        FileSystemViewManager manager = FileSystemViewManager.createViewManager(ctx, metadataConfig,
                viewConfig, HoodieCommonConfig.newBuilder().build(),
                client -> HoodieTableMetadata.create(ctx, client.getStorage(), metadataConfig,
                        client.getBasePath().toString()));
        return (HoodieTableFileSystemView) manager.getFileSystemView(tableMetaClient);
    }

    private HoodieTableMetaClient createHoodieTableMetaClient(HudiMetaClientCacheKey key) {
        LOG.debug("create hudi table meta client for {}", key.getNameMapping().getFullLocalName());
        HMSExternalTable hudiTable = findHudiTable(key.getNameMapping());
        HadoopStorageConfiguration hadoopStorageConfiguration =
                new HadoopStorageConfiguration(hudiTable.getCatalog().getConfiguration());
        return HiveMetaStoreClientHelper.ugiDoAs(
                hudiTable.getCatalog().getConfiguration(),
                () -> HoodieTableMetaClient.builder()
                        .setConf(hadoopStorageConfiguration)
                        .setBasePath(hudiTable.getRemoteTable().getSd().getLocation())
                        .build());
    }

    private TablePartitionValues loadPartitionValuesCacheValue(HudiPartitionCacheKey key) {
        HMSExternalTable hudiTable = findHudiTable(key.getNameMapping());
        HoodieTableMetaClient tableMetaClient = getHoodieTableMetaClient(key.getNameMapping());
        return loadPartitionValues(hudiTable, tableMetaClient, key.getTimestamp(), key.isUseHiveSyncPartition());
    }

    private TablePartitionValues loadPartitionValues(HMSExternalTable table, HoodieTableMetaClient tableMetaClient,
            long timestamp, boolean useHiveSyncPartition) {
        try {
            TablePartitionValues partitionValues = new TablePartitionValues();
            Option<String[]> partitionColumns = tableMetaClient.getTableConfig().getPartitionFields();
            if (!partitionColumns.isPresent() || partitionColumns.get().length == 0) {
                return partitionValues;
            }
            HoodieTimeline timeline = tableMetaClient.getCommitsAndCompactionTimeline().filterCompletedInstants();
            List<String> partitionNames = loadPartitionNames(table, tableMetaClient, timeline, timestamp,
                    useHiveSyncPartition);
            List<String> partitionColumnsList = Arrays.asList(partitionColumns.get());
            partitionValues.addPartitions(partitionNames,
                    partitionNames.stream()
                            .map(partition -> HudiPartitionUtils.parsePartitionValues(partitionColumnsList, partition))
                            .collect(Collectors.toList()),
                    table.getHudiPartitionColumnTypes(timestamp),
                    Collections.nCopies(partitionNames.size(), 0L));
            partitionValues.setLastUpdateTimestamp(timestamp);
            return partitionValues;
        } catch (Exception e) {
            LOG.warn("Failed to get hudi partitions", e);
            throw new CacheException("Failed to get hudi partitions: " + Util.getRootCauseMessage(e), e);
        }
    }

    private List<String> loadPartitionNames(HMSExternalTable table, HoodieTableMetaClient tableMetaClient,
            HoodieTimeline timeline, long timestamp, boolean useHiveSyncPartition) throws Exception {
        Option<HoodieInstant> lastInstant = timeline.lastInstant();
        if (!lastInstant.isPresent()) {
            return Collections.emptyList();
        }
        long lastTimestamp = Long.parseLong(lastInstant.get().requestedTime());
        if (timestamp != lastTimestamp) {
            return HudiPartitionUtils.getPartitionNamesBeforeOrEquals(timeline, String.valueOf(timestamp));
        }
        if (!useHiveSyncPartition) {
            return HudiPartitionUtils.getAllPartitionNames(tableMetaClient);
        }
        HMSExternalCatalog catalog = (HMSExternalCatalog) table.getCatalog();
        List<String> partitionNames = catalog.getClient()
                .listPartitionNames(table.getRemoteDbName(), table.getRemoteName());
        partitionNames = partitionNames.stream().map(FileUtils::unescapePathName).collect(Collectors.toList());
        if (partitionNames.isEmpty()) {
            LOG.warn("Failed to get partitions from hms api, switch it from hudi api.");
            return HudiPartitionUtils.getAllPartitionNames(tableMetaClient);
        }
        return partitionNames;
    }

    private HMSExternalTable findHudiTable(NameMapping nameMapping) {
        ExternalTable dorisTable = findExternalTable(nameMapping, ENGINE);
        if (!(dorisTable instanceof HMSExternalTable)) {
            throw new CacheException("table %s.%s.%s is not hms external table when loading hudi cache",
                    null, nameMapping.getCtlId(), nameMapping.getLocalDbName(), nameMapping.getLocalTblName());
        }
        return (HMSExternalTable) dorisTable;
    }

    private SchemaCacheValue loadSchemaCacheValue(HudiSchemaCacheKey key) {
        ExternalTable dorisTable = findExternalTable(key.getNameMapping(), ENGINE);
        return dorisTable.initSchemaAndUpdateTime(key).orElseThrow(() ->
                new CacheException("failed to load hudi schema cache value for: %s.%s.%s, timestamp: %s",
                        null, key.getNameMapping().getCtlId(), key.getNameMapping().getLocalDbName(),
                        key.getNameMapping().getLocalTblName(), key.getTimestamp()));
    }

    @Override
    protected Map<String, String> catalogPropertyCompatibilityMap() {
        return singleCompatibilityMap(ExternalCatalog.SCHEMA_CACHE_TTL_SECOND, ENTRY_SCHEMA);
    }
}
