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

package org.apache.doris.catalog;

import org.apache.doris.catalog.MaterializedIndex.IndexExtState;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.ClientPool;
import org.apache.doris.common.Config;
import org.apache.doris.common.MarkedCountDownLatch;
import org.apache.doris.common.Pair;
import org.apache.doris.common.Status;
import org.apache.doris.common.ThreadPoolManager;
import org.apache.doris.common.util.DebugPointUtil;
import org.apache.doris.common.util.MasterDaemon;
import org.apache.doris.metric.MetricRepo;
import org.apache.doris.system.Backend;
import org.apache.doris.thrift.BackendService;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TTabletStat;
import org.apache.doris.thrift.TTabletStatResult;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableMap;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/*
 * TabletStatMgr is for collecting tablet(replica) statistics from backends.
 * Each FE will collect by itself.
 */
public class TabletStatMgr extends MasterDaemon {
    private static final Logger LOG = LogManager.getLogger(TabletStatMgr.class);

    private final ExecutorService executor = ThreadPoolManager.newDaemonFixedThreadPool(
            Config.tablet_stat_mgr_threads_num > 0
                    ? Config.tablet_stat_mgr_threads_num
                    : Runtime.getRuntime().availableProcessors(),
            1024, "tablet-stat-mgr", true);

    private MarkedCountDownLatch<Long, Backend> updateTabletStatsLatch = null;

    public TabletStatMgr() {
        super("tablet stat mgr", Config.tablet_stat_update_interval_second * 1000);
    }

    @Override
    protected void runAfterCatalogReady() {
        ImmutableMap<Long, Backend> backends;
        try {
            backends = Env.getCurrentSystemInfo().getAllBackendsByAllCluster();
        } catch (AnalysisException e) {
            LOG.warn("can't get backends info", e);
            return;
        }
        long start = System.currentTimeMillis();
        // no need to get tablet stat if backend is not alive
        List<Backend> aliveBackends = backends.values().stream().filter(Backend::isAlive)
                .collect(Collectors.toList());
        updateTabletStatsLatch = new MarkedCountDownLatch<>(aliveBackends.size());
        aliveBackends.forEach(backend -> {
            updateTabletStatsLatch.addMark(backend.getId(), backend);
            executor.submit(() -> {
                BackendService.Client client = null;
                TNetworkAddress address = null;
                boolean ok = false;
                try {
                    address = new TNetworkAddress(backend.getHost(), backend.getBePort());
                    client = ClientPool.backendPool.borrowObject(address);
                    TTabletStatResult result = client.getTabletStat();
                    if (LOG.isDebugEnabled()) {
                        LOG.debug("get tablet stat from backend: {}, num: {}", backend.getId(),
                                result.getTabletsStatsSize());
                    }
                    updateTabletStat(backend.getId(), result);
                    updateTabletStatsLatch.markedCountDown(backend.getId(), backend);
                    ok = true;
                } catch (Throwable e) {
                    updateTabletStatsLatch.markedCountDownWithStatus(backend.getId(), backend, Status.CANCELLED);
                    LOG.warn("task exec error. backend[{}]", backend.getId(), e);
                }

                try {
                    if (ok) {
                        ClientPool.backendPool.returnObject(address, client);
                    } else {
                        ClientPool.backendPool.invalidateObject(address, client);
                    }
                } catch (Throwable e) {
                    LOG.warn("client pool recyle error. backend[{}]", backend.getId(), e);
                }
            });
        });
        waitForTabletStatUpdate();

        if (LOG.isDebugEnabled()) {
            LOG.debug("finished to get tablet stat of all backends. cost: {} ms",
                    (System.currentTimeMillis() - start));
        }

        // after update replica in all backends, update index row num
        start = System.currentTimeMillis();
        Pair<String, Long> maxTabletSize = Pair.of(/* tablet id= */null, /* byte size= */0L);
        Pair<String, Long> maxPartitionSize = Pair.of(/* partition id= */null, /* byte size= */0L);
        Pair<String, Long> maxTableSize = Pair.of(/* table id= */null, /* byte size= */0L);
        Pair<String, Long> minTabletSize = Pair.of(/* tablet id= */null, /* byte size= */Long.MAX_VALUE);
        Pair<String, Long> minPartitionSize = Pair.of(/* partition id= */null, /* byte size= */Long.MAX_VALUE);
        Pair<String, Long> minTableSize = Pair.of(/* tablet id= */null, /* byte size= */Long.MAX_VALUE);
        long totalTableSize = 0L;
        long tabletCount = 0L;
        long partitionCount = 0L;
        long tableCount = 0L;
        long autoPartitionNearLimitCount = 0L;
        long dynamicPartitionNearLimitCount = 0L;
        List<Long> dbIds = Env.getCurrentInternalCatalog().getDbIds();
        for (Long dbId : dbIds) {
            Database db = Env.getCurrentInternalCatalog().getDbNullable(dbId);
            if (db == null) {
                continue;
            }
            List<Table> tableList = db.getTables();
            for (Table table : tableList) {
                // Will process OlapTable and MTMV
                if (!table.isManagedTable()) {
                    continue;
                }
                tableCount++;
                OlapTable olapTable = (OlapTable) table;

                long tableDataSize = 0L;
                long tableTotalReplicaDataSize = 0L;

                long tableTotalLocalIndexSize = 0L;
                long tableTotalLocalSegmentSize = 0L;
                long tableTotalRemoteIndexSize = 0L;
                long tableTotalRemoteSegmentSize = 0L;

                long tableRemoteDataSize = 0L;

                long tableReplicaCount = 0L;

                long tableRowCount = 0L;

                Long tableChangelogSize = 0L;
                Long tableTotalChangelogSize = 0L;

                if (!table.writeLockIfExist()) {
                    continue;
                }
                try {
                    List<Partition> allPartitions = olapTable.getAllPartitions();
                    // Use getPartitionNum() (excludes temp partitions) for limit check,
                    // consistent with how partition limits are enforced elsewhere.
                    int nonTempPartitionNum = olapTable.getPartitionNum();
                    partitionCount += allPartitions.size();
                    // Check if this table's partition count is near the limit (>80%)
                    if (olapTable.getPartitionInfo().enableAutomaticPartition()) {
                        int limit = Config.max_auto_partition_num;
                        if (nonTempPartitionNum > limit * 8L / 10) {
                            autoPartitionNearLimitCount++;
                        }
                    }
                    if (olapTable.dynamicPartitionExists()
                            && olapTable.getTableProperty().getDynamicPartitionProperty().getEnable()) {
                        int limit = Config.max_dynamic_partition_num;
                        if (nonTempPartitionNum > limit * 8L / 10) {
                            dynamicPartitionNearLimitCount++;
                        }
                    }
                    for (Partition partition : allPartitions) {
                        long partitionDataSize = 0L;
                        long version = partition.getVisibleVersion();
                        for (MaterializedIndex index
                                : partition.getMaterializedIndices(IndexExtState.VISIBLE, true)) {
                            long indexRowCount = 0L;
                            long indexReportVersion = Long.MAX_VALUE;
                            long maxReportVersion = -1;
                            long requiredReportVersion = index.getChangelogRowCountReportVersion();
                            boolean indexReported = true;
                            boolean anyTabletReported = false;
                            List<Tablet> tablets = index.getTablets();
                            tabletCount += tablets.size();
                            for (Tablet tablet : tablets) {

                                long tabletDataSize = 0L;
                                long tabletRemoteDataSize = 0L;

                                long tabletRowCount = Long.MAX_VALUE;
                                long tabletReportVersion = -1;

                                Long tabletChangelogSize = 0L;

                                boolean tabletReported = false;
                                for (Replica replica : tablet.getReplicas()) {
                                    Replica.RowCountReport report = replica.getRowCountReport();
                                    long reportVersion = report == null ? 0 : report.version();
                                    LOG.debug("Table {} replica {} current version {}, report version {}",
                                            olapTable.getName(), replica.getId(), replica.getVersion(), reportVersion);
                                    // Replica with less row count is more accurate than the others
                                    // when replicas' version are identical. Because less row count
                                    // means this replica does more compaction than the others.
                                    boolean replicaReported = reportVersion == -1
                                            || reportVersion > Partition.PARTITION_INIT_VERSION
                                            || reportVersion == Partition.PARTITION_INIT_VERSION
                                                    && replica.getVersion() == Partition.PARTITION_INIT_VERSION;
                                    long replicaRows = index.isChangelog() && report != null
                                            ? report.rows() : replica.getRowCount();
                                    // An unreported changelog replica still has the default zero. Choosing it
                                    // over a reported replica would erase a useful positive estimate.
                                    boolean selectReplica = index.isChangelog()
                                            ? replicaReported && reportVersion >= requiredReportVersion
                                                    && (!tabletReported || reportVersion > tabletReportVersion
                                                            || reportVersion == tabletReportVersion
                                                                    && replicaRows < tabletRowCount)
                                            : replicaRows < tabletRowCount;
                                    if (replica.checkVersionCatchUp(version, false)
                                            && replicaRows >= 0 && selectReplica) {
                                        tabletReported = replicaReported;
                                        tabletRowCount = replicaRows;
                                        tabletReportVersion = reportVersion;
                                    }

                                    if (replica.getDataSize() > tabletDataSize) {
                                        tabletDataSize = replica.getDataSize();
                                    }
                                    tableTotalReplicaDataSize += replica.getDataSize();

                                    if (replica.getRemoteDataSize() > tabletRemoteDataSize) {
                                        tabletRemoteDataSize = replica.getRemoteDataSize();
                                    }
                                    tableReplicaCount++;
                                    tableTotalLocalIndexSize += replica.getLocalInvertedIndexSize();
                                    tableTotalLocalSegmentSize += replica.getLocalSegmentSize();
                                    tableTotalRemoteIndexSize += replica.getRemoteInvertedIndexSize();
                                    tableTotalRemoteSegmentSize += replica.getRemoteSegmentSize();

                                    // Changelog is now an independent index. Its data is counted in table data size
                                    // for quota, and also tracked separately as changelog size.
                                    if (index.isChangelog()) {
                                        if (replica.getDataSize() > tabletChangelogSize) {
                                            tabletChangelogSize = replica.getDataSize();
                                        }
                                        tableTotalChangelogSize += replica.getDataSize();
                                    }
                                }

                                tableDataSize += tabletDataSize;
                                partitionDataSize += tabletDataSize;
                                tableRemoteDataSize += tabletRemoteDataSize;
                                if (maxTabletSize.second <= tabletDataSize) {
                                    maxTabletSize = Pair.of("" + tablet.getId(), tabletDataSize);
                                }
                                if (minTabletSize.second >= tabletDataSize) {
                                    minTabletSize = Pair.of("" + tablet.getId(), tabletDataSize);
                                }

                                // When all BEs are down, avoid set Long.MAX_VALUE to index and table row count. Use 0.
                                if (tabletRowCount == Long.MAX_VALUE) {
                                    tabletRowCount = 0L;
                                }
                                indexRowCount += tabletRowCount;
                                indexReportVersion = Math.min(indexReportVersion, tabletReportVersion);
                                maxReportVersion = Math.max(maxReportVersion, tabletReportVersion);
                                if (!index.isChangelog()) {
                                    tableRowCount += tabletRowCount;
                                }
                                // Only when all tablets of this index are reported, we set indexReported to true.
                                indexReported = indexReported && tabletReported;
                                anyTabletReported |= tabletReported;

                                tableChangelogSize += tabletChangelogSize;
                            } // end for tablets
                            // Suspend publication rather than only the daemon entry, so a report
                            // already in flight cannot mask the immediate-count regression test.
                            if (DebugPointUtil.isEnable("FE.TabletStatMgr.updateIndexRowCount.disabled")) {
                                continue;
                            }
                            // No report is different from an empty report: keep immediate changelog
                            // estimates until at least one tablet has supplied a valid retained count.
                            if (!index.isChangelog()) {
                                index.setReportedRowCount(indexRowCount, indexReported);
                            } else if (anyTabletReported || indexReported) {
                                index.setChangelogReportedRowCount(indexRowCount, indexReported,
                                        tablets.isEmpty() ? -1 : indexReportVersion, maxReportVersion);
                            }
                            LOG.debug("Table {} index {} all tablets reported[{}], row count {}",
                                    olapTable.getName(), olapTable.getIndexNameById(index.getId()),
                                    indexReported, indexRowCount);
                        } // end for indices
                        if (maxPartitionSize.second <= partitionDataSize) {
                            maxPartitionSize = Pair.of("" + partition.getId(), partitionDataSize);
                        }
                        if (minPartitionSize.second >= partitionDataSize) {
                            minPartitionSize = Pair.of("" + partition.getId(), partitionDataSize);
                        }
                    } // end for partitions
                    if (maxTableSize.second <= tableDataSize) {
                        maxTableSize = Pair.of("" + table.getId(), tableDataSize);
                    }
                    if (minTableSize.second >= tableDataSize) {
                        minTableSize = Pair.of("" + table.getId(), tableDataSize);
                    }

                    // The write lock serializes retained counts with transaction visibility deltas.
                    olapTable.setStatistics(new OlapTable.Statistics(db.getName(), table.getName(),
                            tableDataSize, tableTotalReplicaDataSize,
                            tableRemoteDataSize, tableReplicaCount, tableRowCount, 0L, 0L,
                            tableTotalLocalIndexSize, tableTotalLocalSegmentSize,
                            tableTotalRemoteIndexSize, tableTotalRemoteSegmentSize,
                            tableChangelogSize, tableTotalChangelogSize));

                    if (LOG.isDebugEnabled()) {
                        LOG.debug("finished to set row num for table: {} in database: {}",
                                 table.getName(), db.getFullName());
                    }
                } finally {
                    table.writeUnlock();
                }
                totalTableSize += tableDataSize;
            }
        }

        if (MetricRepo.isInit) {
            MetricRepo.GAUGE_MAX_TABLE_SIZE_BYTES.setValue(maxTableSize.second);
            MetricRepo.GAUGE_MAX_PARTITION_SIZE_BYTES.setValue(maxPartitionSize.second);
            MetricRepo.GAUGE_MAX_TABLET_SIZE_BYTES.setValue(maxTabletSize.second);
            long minTableSizeTmp = minTableSize.second == Long.MAX_VALUE ? 0 : minTableSize.second;
            MetricRepo.GAUGE_MIN_TABLE_SIZE_BYTES.setValue(minTableSizeTmp);
            long minPartitionSizeTmp = minPartitionSize.second == Long.MAX_VALUE ? 0 : minPartitionSize.second;
            MetricRepo.GAUGE_MIN_PARTITION_SIZE_BYTES.setValue(minPartitionSizeTmp);
            long minTabletSizeTmp = minTabletSize.second == Long.MAX_VALUE ? 0 : minTabletSize.second;
            MetricRepo.GAUGE_MIN_TABLET_SIZE_BYTES.setValue(minTabletSizeTmp);
            // avoid ArithmeticException: / by zero
            long avgTableSize = totalTableSize / Math.max(1, tableCount);
            MetricRepo.GAUGE_AVG_TABLE_SIZE_BYTES.setValue(avgTableSize);
            // avoid ArithmeticException: / by zero
            long avgPartitionSize = totalTableSize / Math.max(1, partitionCount);
            MetricRepo.GAUGE_AVG_PARTITION_SIZE_BYTES.setValue(avgPartitionSize);
            // avoid ArithmeticException: / by zero
            long avgTabletSize = totalTableSize / Math.max(1, tabletCount);
            MetricRepo.GAUGE_AVG_TABLET_SIZE_BYTES.setValue(avgTabletSize);
            MetricRepo.GAUGE_AUTO_PARTITION_NEAR_LIMIT.setValue(autoPartitionNearLimitCount);
            MetricRepo.GAUGE_DYNAMIC_PARTITION_NEAR_LIMIT.setValue(dynamicPartitionNearLimitCount);

            LOG.info("OlapTable num=" + tableCount
                    + ", partition num=" + partitionCount + ", tablet num=" + tabletCount
                    + ", max tablet byte size=" + maxTabletSize.second
                    + "(tablet_id=" + maxTabletSize.first + ")"
                    + ", min tablet byte size=" + minTabletSizeTmp
                    + "(tablet_id=" + minTabletSize.first + ")"
                    + ", avg tablet byte size=" + avgTabletSize
                    + ", max partition byte size=" + maxPartitionSize.second
                    + "(partition_id=" + maxPartitionSize.first + ")"
                    + ", min partition byte size=" + minPartitionSizeTmp
                    + "(partition_id=" + minPartitionSize.first + ")"
                    + ", avg partition byte size=" + avgPartitionSize
                    + ", max table byte size=" + maxTableSize.second + "(table_id=" + maxTableSize.first + ")"
                    + ", min table byte size=" + minTableSizeTmp + "(table_id=" + minTableSize.first + ")"
                    + ", avg table byte size=" + avgTableSize);
        }

        LOG.info("finished to update index row num of all databases. cost: {} ms",
                (System.currentTimeMillis() - start));
    }

    public void waitForTabletStatUpdate() {
        boolean ok = true;
        try {
            if (!updateTabletStatsLatch.await(600, TimeUnit.SECONDS)) {
                LOG.info("timeout waiting {} update tablet stats tasks finish after {} seconds.",
                        updateTabletStatsLatch.getCount(), 600);
                ok = false;
            }
        } catch (InterruptedException e) {
            LOG.warn("InterruptedException, {}", this, e);
        }
        if (!ok || !updateTabletStatsLatch.getStatus().ok()) {
            List<Long> unfinishedBackendIds = updateTabletStatsLatch.getLeftMarks().stream()
                    .map(Map.Entry::getKey).collect(Collectors.toList());
            Status status = Status.TIMEOUT;
            if (!updateTabletStatsLatch.getStatus().ok()) {
                status = updateTabletStatsLatch.getStatus();
            }
            LOG.warn("Failed to update tablet stats reason: {}, unfinished backends: {}",
                    status.getErrorMsg(), unfinishedBackendIds);
            if (MetricRepo.isInit) {
                MetricRepo.COUNTER_UPDATE_TABLET_STAT_FAILED.increase(1L);
            }
        }
    }

    @VisibleForTesting
    void updateTabletStat(Long beId, TTabletStatResult result) {
        TabletInvertedIndex invertedIndex = Env.getCurrentInvertedIndex();
        if (result.isSetTabletStatList()) {
            for (TTabletStat stat : result.getTabletStatList()) {
                TabletMeta meta = invertedIndex.getTabletMeta(stat.getTabletId());
                if (meta != null) {
                    Replica replica;
                    try {
                        replica = invertedIndex.getReplica(stat.getTabletId(), beId);
                    } catch (IllegalStateException e) {
                        LOG.debug("skip stale tablet stat update for tablet {} on backend {}: {}",
                                stat.getTabletId(), beId, e.getMessage());
                        continue;
                    }
                    if (replica != null) {
                        replica.setDataSize(stat.getDataSize());
                        replica.setRemoteDataSize(stat.getRemoteDataSize());
                        replica.setLocalInvertedIndexSize(stat.getLocalIndexSize());
                        replica.setLocalSegmentSize(stat.getLocalSegmentSize());
                        replica.setRemoteInvertedIndexSize(stat.getRemoteIndexSize());
                        replica.setRemoteSegmentSize(stat.getRemoteSegmentSize());
                        long version = stat.isSetVisibleVersion() ? stat.getVisibleVersion() : -1;
                        replica.updateRowCountReport(stat.getRowCount(), version, meta.isChangelog());
                        replica.setTotalVersionCount(stat.getTotalVersionCount());
                        replica.setVisibleVersionCount(stat.isSetVisibleVersionCount() ? stat.getVisibleVersionCount()
                                : stat.getTotalVersionCount());
                    }
                }
            }
        } else {
            for (Map.Entry<Long, TTabletStat> entry : result.getTabletsStats().entrySet()) {
                if (invertedIndex.getTabletMeta(entry.getKey()) == null) {
                    // the replica is obsolete, ignore it.
                    continue;
                }
                Replica replica;
                try {
                    replica = invertedIndex.getReplica(entry.getKey(), beId);
                } catch (IllegalStateException e) {
                    LOG.debug("skip stale tablet stat update for tablet {} on backend {}: {}",
                            entry.getKey(), beId, e.getMessage());
                    continue;
                }
                if (replica == null) {
                    // replica may be deleted from catalog, ignore it.
                    continue;
                }
                // TODO(cmy) no db lock protected. I think it is ok even we get wrong row num
                replica.setDataSize(entry.getValue().getDataSize());
                replica.setRowCount(entry.getValue().getRowCount());
            }
        }
    }
}
